use super::*;

struct Pending<M: Machine> {
    request: Request<M>,
    lsn: u64,
}
struct Durable<M: Machine> {
    reply: DurableReply<M>,
    permits: Permits,
}
enum DurableReply<M: Machine> {
    Applied(AppliedReply),
    Unapplied {
        record: M::Record,
        lsn: Lsn,
        reply: AppendReply<M>,
    },
}

fn apply<M: Machine>(
    machine: &mut M,
    applied_lsn: &mut Lsn,
    lsn: Lsn,
    record: M::Record,
    reply: AppendReply<M>,
    fail: impl FnOnce(&io::Error),
) -> io::Result<AppliedReply> {
    machine.apply(lsn, record).inspect_err(fail)?;
    *applied_lsn = lsn;
    Ok(match reply {
        AppendReply::Sequence(done) => AppliedReply::Sequence(done, lsn),
        AppendReply::Project(prepare) => AppliedReply::Project(prepare(machine, lsn)),
    })
}

enum AppliedReply {
    Sequence(oneshot::Sender<Lsn>, Lsn),
    Project(Publish),
}
impl AppliedReply {
    fn send(self) {
        match self {
            Self::Sequence(done, lsn) => {
                let _ = done.send(lsn);
            }
            Self::Project(publish) => publish(),
        }
    }
}
type SyncBatch<M> = LocalBoxFuture<'static, (Vec<Durable<M>>, io::Result<()>)>;
type WriteBatch<M> = LocalBoxFuture<'static, (Vec<Pending<M>>, io::Result<()>)>;
type SnapshotIo = LocalBoxFuture<'static, io::Result<Option<disk::Snapshot>>>;

enum Checkpoint {
    Encoding(SnapshotIo),
    Ready(Option<disk::Snapshot>),
    Cleaning(SnapshotIo),
}

impl Checkpoint {
    async fn wait(&mut self) -> io::Result<Option<disk::Snapshot>> {
        match self {
            Self::Encoding(work) | Self::Cleaning(work) => work.await,
            Self::Ready(_) => std::future::pending().await,
        }
    }
}

pub(crate) async fn run<M: Machine>(
    mut disk: disk::Disk,
    mut machine: M,
    recovered_lsn: Lsn,
    mut receive: mpsc::Receiver<Request<M>>,
    policy: Arc<std::sync::RwLock<Option<Arc<dyn Maintenance>>>>,
    snapshot_slots: Arc<Semaphore>,
    life: Arc<lifecycle::Life>,
) -> io::Result<()> {
    let mut write: Option<WriteBatch<M>> = None;
    let mut sync: Option<SyncBatch<M>> = None;
    let mut durable = Vec::new();
    let mut barrier: Option<Request<M>> = None;
    let mut checkpoint: Option<Checkpoint> = None;
    let mut checkpoint_completion: Option<watch::Sender<bool>> = None;
    let mut pending_checkpoint: Option<watch::Sender<bool>> = None;
    let mut closed = false;
    let mut next_lsn = recovered_lsn;
    let mut applied_lsn = recovered_lsn;
    let fail = |_: &io::Error| life.fail();
    let result=async {
        loop {
            if life.failed() {return Err(stopped());}
            let checkpoints_started = life.checkpoints_started();
            let checkpoint_ready = checkpoints_started && !life.maintenance_stopped();
            // Coalesce callers by snapshot cut and release queue admission.
            // Appends holding maintenance permits must remain admissible while
            // a snapshot waits for those permits; no per-caller list is retained.
            if matches!(barrier.as_ref().map(|r| &r.command), Some(Command::Checkpoint(_))) {
                let request = barrier.take().unwrap();
                if let Request { command: Command::Checkpoint(done), _permits: permits } = request {
                    let completion = pending_checkpoint.get_or_insert_with(|| watch::channel(false).0);
                    drop(permits);
                    let _ = done.send(completion.subscribe());
                }
            }
            if sync.is_none() && !durable.is_empty() {
                let requests=std::mem::take(&mut durable);let sync_io=disk.sync();
                sync=Some(Box::pin(async move {(requests,sync_io.await)}));
            }
            if write.is_none() && sync.is_none() {
                if matches!(checkpoint, Some(Checkpoint::Ready(_))) {
                    let Some(Checkpoint::Ready(snapshot)) = checkpoint.take() else { unreachable!() };
                    if let Some(snapshot) = snapshot.filter(|_| !life.maintenance_stopped()) {
                        if disk.publish_snapshot(&snapshot, &life).await.inspect_err(fail)? {
                            checkpoint = Some(Checkpoint::Cleaning(disk.clean_snapshot(snapshot, life.clone())));
                            continue;
                        }
                    }
                    drop(checkpoint_completion.take());
                    disk.discard_snapshot().await;
                    continue;
                }
                if matches!(barrier.as_ref().map(|r|&r.command),Some(Command::Query(_))) {
                    disk.sync().await.inspect_err(fail)?;
                    let request=barrier.take().unwrap();
                    if let Request { command: Command::Query(query), _permits: permits } = request {
                        drop(permits);
                        query(&machine);
                    }
                    continue;
                } else if checkpoint_ready && checkpoint.is_none() && (pending_checkpoint.is_some() || disk.checkpoint_due()) {
                    let snapshot=machine.snapshot().inspect_err(fail)?;
                    let generation=disk.begin_checkpoint().await.inspect_err(fail)?;
                    checkpoint = Some(Checkpoint::Encoding(disk.snapshot::<M>(
                        generation,
                        applied_lsn,
                        snapshot,
                        policy.read().unwrap().clone(),
                        snapshot_slots.clone(),
                        life.clone(),
                    )));
                    checkpoint_completion=pending_checkpoint.take();
                }
            }
            if closed && write.is_none() && sync.is_none() && checkpoint.is_none() && barrier.is_none() {
                disk.sync().await.inspect_err(fail)?;
                return Ok(());
            }
            tokio::select! {
                () = life.failure() => return Err(stopped()),
                () = life.checkpoint_start(), if !checkpoints_started => {}
                result=async {sync.as_mut().unwrap().await}, if sync.is_some()=>{
                    sync=None;let (requests,result)=result;result.inspect_err(fail)?;
                    for pending in requests {
                        let reply = match pending.reply {
                            DurableReply::Applied(reply) => reply,
                            DurableReply::Unapplied { record, lsn, reply } => {
                                apply(&mut machine, &mut applied_lsn, lsn, record, reply, fail)?
                            }
                        };
                        drop(pending.permits);
                        reply.send();
                    }
                }
                result=async {checkpoint.as_mut().unwrap().wait().await}, if checkpoint.is_some()=>{
                    let completed = checkpoint.take();
                    let snapshot = result.inspect_err(fail)?;
                    if matches!(completed, Some(Checkpoint::Cleaning(_))) {
                        if let Some(_snapshot) = snapshot {
                            disk.finish_cleanup().await.inspect_err(fail)?;
                            if let Some(completion) = checkpoint_completion.take() { completion.send_replace(true); }
                        } else {
                            drop(checkpoint_completion.take());
                        }
                    } else {
                        checkpoint = Some(Checkpoint::Ready(snapshot));
                    }
                }
                result=async {write.as_mut().unwrap().await}, if write.is_some()=>{
                    write=None;
                    let (requests,result)=result;result.inspect_err(fail)?;
                    for pending in requests {
                        let Request { command, _permits: permits } = pending.request;
                        if let Command::Append{record,bytes,ack,reply}=command {
                            let lsn = pending.lsn;
                            drop(bytes);
                            if M::APPLY_AFTER_SYNC {
                                durable.push(Durable {
                                    reply: DurableReply::Unapplied { record, lsn, reply },
                                    permits,
                                });
                            } else {
                                let reply = apply(&mut machine, &mut applied_lsn, lsn, record, reply, fail)?;
                                if ack == Ack::Durable {
                                    durable.push(Durable { reply: DurableReply::Applied(reply), permits });
                                } else {
                                    drop(permits);
                                    reply.send();
                                }
                            }
                        }
                    }
                }
                // Do not extend the log beyond an unfinished batch. Ordering
                // only apply/ack lets later pwrite calls leave an interior hole
                // after process loss, which is not a recoverable torn tail.
                request=receive.recv(), if !closed && write.is_none() && barrier.is_none()
                    && !matches!(checkpoint, Some(Checkpoint::Ready(_)))
                    && (!checkpoint_ready || !disk.checkpoint_due() || checkpoint.is_some())=>{
                    let Some(request)=request else {closed=true;continue;};
                    if !matches!(request.command,Command::Append{..}) {barrier=Some(request);continue;}
                    let mut requests=vec![request];let mut bytes=Vec::new();let mut pending=Vec::new();
                    loop {
                        let request=requests.pop().unwrap();
                        let Command::Append{bytes:body,..}=&request.command else {unreachable!()};
                        next_lsn=next_lsn.checked_add(1).ok_or_else(||invalid("journal LSN overflow")).inspect_err(fail)?;
                        frame::encode_into(&mut bytes,next_lsn,body).inspect_err(fail)?;
                        pending.push(Pending{request,lsn:next_lsn});
                        if pending.len()>=256 || bytes.len()>=256<<10 {break;}
                        match receive.try_recv() {Ok(r) if matches!(r.command,Command::Append{..})=>requests.push(r),Ok(r)=>{barrier=Some(r);break;},Err(_)=>break}
                    }
                    let write_io = disk.append(bytes.into()).inspect_err(fail)?;
                    write=Some(Box::pin(async move {(pending,write_io.await)}));
                }
            }
        }
    }.await;
    life.close();
    // Waiting callers can hold the maintenance permit needed by the snapshot.
    // Fail their replies before draining I/O, while retaining the stream lease.
    drop(receive);
    drop(barrier);
    drop(checkpoint_completion);
    drop(pending_checkpoint);
    drop(durable);
    // Accepted native I/O retains its buffers/descriptors and lease even after
    // another operation failed. Do not race a reopen against abandoned writes.
    if let Some(write) = write {
        let _ = write.await;
    }
    if let Some(sync) = sync {
        let _ = sync.await;
    }
    if let Some(Checkpoint::Encoding(work) | Checkpoint::Cleaning(work)) = checkpoint {
        let _ = work.await;
    }
    result?;
    Ok(())
}
