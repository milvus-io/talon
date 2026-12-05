use super::*;

/// Origin execution seam. Service-auth methods and explicit request-scoped
/// presigned methods are separate so one can never silently substitute for the
/// other.
#[async_trait]
pub trait S3Origin: Send + Sync + 'static {
    async fn head(
        &self,
        object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String>;

    async fn get(
        &self,
        object: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String>;

    async fn list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String>;

    async fn head_bucket(&self, _bucket: &str) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement HeadBucket".into())
    }

    async fn list_v1(
        &self,
        _bucket: &str,
        _prefix: &str,
        _delimiter: Option<&str>,
        _marker: Option<&str>,
        _max_keys: u32,
        _encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement ListObjects V1".into())
    }

    async fn put_body(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
        _body: HttpRequestBody,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement PUT".into())
    }

    async fn put_file(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
        _path: &std::path::Path,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement file PUT".into())
    }

    async fn copy(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement CopyObject".into())
    }

    async fn delete(
        &self,
        _object: &ObjectId,
        _conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement DELETE".into())
    }

    async fn delete_objects(
        &self,
        _bucket: &str,
        _headers: &[(String, String)],
        _body: Bytes,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement DeleteObjects".into())
    }

    async fn multipart(&self, _request: S3MultipartRequest<'_>) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement multipart requests".into())
    }

    async fn multipart_body(
        &self,
        _request: S3MultipartRequest<'_>,
        _body: HttpRequestBody,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement multipart request bodies".into())
    }

    async fn multipart_file(
        &self,
        _request: S3MultipartRequest<'_>,
        _path: &std::path::Path,
        _len: u64,
        _payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement multipart file bodies".into())
    }

    async fn presigned_object(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &S3PresignedQuery,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement presigned requests".into())
    }

    async fn presigned_object_stream(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &S3PresignedQuery,
        _headers: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        Err("S3 origin does not implement streaming presigned requests".into())
    }

    async fn presigned_object_body(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &S3PresignedQuery,
        _headers: &[(String, String)],
        _body: HttpRequestBody,
        _len: u64,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement presigned request bodies".into())
    }

    async fn presigned_object_file(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &S3PresignedQuery,
        _headers: &[(String, String)],
        _path: &std::path::Path,
        _len: u64,
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement presigned request files".into())
    }

    async fn presigned_bucket(
        &self,
        _method: Method,
        _bucket: &str,
        _credential: &S3PresignedQuery,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("S3 origin does not implement bucket presigned requests".into())
    }
}

#[async_trait]
impl S3Origin for S3Backend {
    async fn head(
        &self,
        object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_head_raw(object, conditions).await
    }

    async fn get(
        &self,
        object: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        self.execute_get_stream_raw(object, range, conditions).await
    }

    async fn list(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        self.execute_list_raw(
            bucket,
            prefix,
            delimiter,
            continuation_token,
            max_keys,
            encoding_type,
        )
        .await
    }

    async fn head_bucket(&self, bucket: &str) -> Result<HttpResponse, String> {
        self.execute_head_bucket_raw(bucket).await
    }

    async fn list_v1(
        &self,
        bucket: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_keys: u32,
        encoding_type: Option<&str>,
    ) -> Result<HttpResponse, String> {
        self.execute_list_v1_raw(bucket, prefix, delimiter, marker, max_keys, encoding_type)
            .await
    }

    async fn put_body(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.execute_put_body_raw(object, headers, body, len, payload_hash)
            .await
    }

    async fn put_file(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
        path: &std::path::Path,
        len: u64,
        payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.execute_put_file_raw(object, headers, path, len, payload_hash)
            .await
    }

    async fn copy(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_copy_raw(object, headers).await
    }

    async fn delete(
        &self,
        object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_delete_raw(object, conditions).await
    }

    async fn delete_objects(
        &self,
        bucket: &str,
        headers: &[(String, String)],
        body: Bytes,
    ) -> Result<HttpResponse, String> {
        self.execute_delete_objects_raw(bucket, headers, body).await
    }

    async fn multipart(&self, request: S3MultipartRequest<'_>) -> Result<HttpResponse, String> {
        self.execute_multipart_raw(request).await
    }

    async fn multipart_body(
        &self,
        request: S3MultipartRequest<'_>,
        body: HttpRequestBody,
        len: u64,
        payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.execute_multipart_body_raw(request, body, len, payload_hash)
            .await
    }

    async fn multipart_file(
        &self,
        request: S3MultipartRequest<'_>,
        path: &std::path::Path,
        len: u64,
        payload_hash: &str,
    ) -> Result<HttpResponse, String> {
        self.execute_multipart_file_raw(request, path, len, payload_hash)
            .await
    }

    async fn presigned_object(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_presigned_raw(method, object, credential, headers)
            .await
    }

    async fn presigned_object_stream(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        self.execute_presigned_stream_raw(method, object, credential, headers)
            .await
    }

    async fn presigned_object_body(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, String> {
        self.execute_presigned_body_raw(method, object, credential, headers, body, len)
            .await
    }

    async fn presigned_object_file(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
        path: &std::path::Path,
        len: u64,
    ) -> Result<HttpResponse, String> {
        self.execute_presigned_file_raw(method, object, credential, headers, path, len)
            .await
    }

    async fn presigned_bucket(
        &self,
        method: Method,
        bucket: &str,
        credential: &S3PresignedQuery,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_presigned_bucket_raw(method, bucket, credential, headers)
            .await
    }
}
