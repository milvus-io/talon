use super::*;

impl S3Backend {
    /// Execute a raw metadata request while forwarding only validated
    /// conditional headers supplied by a protocol adapter.
    pub async fn execute_head_raw(
        &self,
        obj: &ObjectId,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Head, self.object_url(obj), conditions.to_vec())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a raw bucket existence probe (`HEAD /<bucket>`).
    ///
    /// The origin stays authoritative: its 200/404/403 status passes back
    /// unchanged so a client can distinguish a missing bucket from a denied
    /// one.
    pub async fn execute_head_bucket_raw(
        &self,
        bucket: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Head, self.bucket_url(bucket), Vec::new())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a whole or ranged GET without buffering its response body.
    pub async fn execute_get_stream_raw(
        &self,
        obj: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpStreamResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut headers = Vec::new();
                if let Some((start, end)) = range {
                    headers.push(("range".into(), format!("bytes={start}-{end}")));
                }
                headers.extend_from_slice(conditions);
                HttpRequest::new(Method::Get, self.object_url(obj), headers)
            })
            .await?;
        self.http.execute_stream(request).await
    }

    fn presigned_object_request(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> HttpRequest {
        HttpRequest::new(
            method,
            format!("{}?{}", self.object_url(obj), credential.expose_secret()),
            headers.to_vec(),
        )
    }

    /// Execute a bodyless object request using only the supplied presigned
    /// query. Configured service credentials are not added or used.
    pub async fn execute_presigned_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute(self.presigned_object_request(method, obj, credential, headers))
            .await
    }

    /// Execute a streaming object request using only the supplied presigned
    /// query.
    pub async fn execute_presigned_stream_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpStreamResponse, String> {
        self.http
            .execute_stream(self.presigned_object_request(method, obj, credential, headers))
            .await
    }

    /// Execute a single-use request body using only the supplied presigned
    /// query.
    pub async fn execute_presigned_body_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute_body(
                self.presigned_object_request(method, obj, credential, headers),
                body,
                len,
            )
            .await
    }

    /// Execute a staged request body using only the supplied presigned query.
    pub async fn execute_presigned_file_raw(
        &self,
        method: Method,
        obj: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        path: &Path,
        len: u64,
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute_file(
                self.presigned_object_request(method, obj, credential, headers),
                path,
                len,
            )
            .await
    }

    /// Execute a bucket-scoped request, such as ListObjectsV2, preserving the
    /// client's complete presigned query byte-for-byte.
    pub async fn execute_presigned_bucket_raw(
        &self,
        method: Method,
        bucket: &str,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        self.http
            .execute(HttpRequest::new(
                method,
                format!("{}?{}", self.bucket_url(bucket), credential.expose_secret()),
                headers.to_vec(),
            ))
            .await
    }

    /// Execute one raw ListObjectsV2 page.
    pub async fn execute_list_raw(
        &self,
        list: S3ListRequest<'_>,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut query = format!("list-type=2&max-keys={}", list.max_keys.min(1000));
                if !list.prefix.is_empty() {
                    query.push_str("&prefix=");
                    query.push_str(&encode_query_value(list.prefix));
                }
                if let Some(delimiter) = list.delimiter {
                    query.push_str("&delimiter=");
                    query.push_str(&encode_query_value(delimiter));
                }
                if let Some(token) = list.continuation_token {
                    query.push_str("&continuation-token=");
                    query.push_str(&encode_query_value(token));
                }
                if let Some(encoding_type) = list.encoding_type {
                    query.push_str("&encoding-type=");
                    query.push_str(&encode_query_value(encoding_type));
                }
                if let Some(fetch_owner) = list.fetch_owner {
                    query.push_str(&format!("&fetch-owner={fetch_owner}"));
                }
                HttpRequest::new(
                    Method::Get,
                    format!("{}?{query}", self.bucket_url(list.bucket)),
                    Vec::new(),
                )
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute one raw ListObjects (V1) page. The V1 response body
    /// (`ListBucketResult` with `Marker`/`NextMarker` pagination) passes back
    /// unchanged; the origin already speaks V1 so nothing is translated.
    pub async fn execute_list_v1_raw(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut query = format!("max-keys={}", max_keys.min(1000));
                if !prefix.is_empty() {
                    query.push_str("&prefix=");
                    query.push_str(&encode_query_value(prefix));
                }
                if let Some(delimiter) = delimiter {
                    query.push_str("&delimiter=");
                    query.push_str(&encode_query_value(delimiter));
                }
                if let Some(marker) = marker {
                    query.push_str("&marker=");
                    query.push_str(&encode_query_value(marker));
                }
                if let Some(encoding_type) = encoding_type {
                    query.push_str("&encoding-type=");
                    query.push_str(&encode_query_value(encoding_type));
                }
                HttpRequest::new(
                    Method::Get,
                    format!("{}?{query}", self.bucket_url(bucket)),
                    Vec::new(),
                )
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a single-use streaming PUT. The payload declaration is signed
    /// by the scoped origin credential and the body is never retried here.
    pub async fn execute_put_body_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut request = self.build_streamed_put(obj, len);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute_body(request, body, len).await
    }

    /// Execute a PUT from a verified spool file without buffering it in memory.
    pub async fn execute_put_file_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
        path: &Path,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut request = self.build_streamed_put(obj, len);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute_file(request, path, len).await
    }

    /// Execute CopyObject. `headers` contains only adapter-validated copy and
    /// metadata headers; incoming client credentials are never accepted here.
    pub async fn execute_copy_raw(
        &self,
        obj: &ObjectId,
        headers: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut request = self.build_streamed_put(obj, 0);
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute an idempotent raw object DELETE with validated conditions.
    pub async fn execute_delete_raw(
        &self,
        obj: &ObjectId,
        conditions: &[(String, String)],
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                HttpRequest::new(Method::Delete, self.object_url(obj), conditions.to_vec())
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a batch DeleteObjects (`POST /{bucket}?delete`) with an
    /// adapter-validated XML body. `headers` carries only sanitized client
    /// headers such as `content-md5`; the origin's per-key Deleted/Error
    /// result passes back unchanged.
    pub async fn execute_delete_objects_raw(
        &self,
        bucket: &str,
        headers: &[(String, String)],
        body: bytes::Bytes,
    ) -> std::result::Result<HttpResponse, String> {
        let request = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut request = HttpRequest::with_body(
                    Method::Post,
                    format!("{}?delete=", self.bucket_url(bucket)),
                    Vec::new(),
                    body,
                );
                request
                    .headers
                    .push(("content-length".into(), request.body.len().to_string()));
                request.headers.extend_from_slice(headers);
                request
            })
            .await?;
        self.http.execute(request).await
    }

    /// Execute a bodyless multipart request with an adapter-validated query.
    pub async fn execute_multipart_raw(
        &self,
        request: S3MultipartRequest<'_>,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Buffered, || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute(outgoing).await
    }

    /// Execute a single-use multipart request body without implicit replay.
    pub async fn execute_multipart_body_raw(
        &self,
        request: S3MultipartRequest<'_>,
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing
                    .headers
                    .push(("content-length".into(), len.to_string()));
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute_body(outgoing, body, len).await
    }

    /// Execute a multipart request from a verified spool file.
    pub async fn execute_multipart_file_raw(
        &self,
        request: S3MultipartRequest<'_>,
        path: &Path,
        len: u64,
        payload_hash: &str,
    ) -> std::result::Result<HttpResponse, String> {
        let outgoing = self
            .prepare_and_sign(PayloadHash::Precomputed(payload_hash), || {
                let mut outgoing = HttpRequest::new(
                    request.method,
                    format!("{}?{}", self.object_url(request.object), request.query),
                    Vec::new(),
                );
                outgoing
                    .headers
                    .push(("content-length".into(), len.to_string()));
                outgoing.headers.extend_from_slice(request.headers);
                outgoing
            })
            .await?;
        self.http.execute_file(outgoing, path, len).await
    }
}
