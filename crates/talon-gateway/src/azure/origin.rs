use super::*;

/// Origin seam. Service-auth methods and explicit request-scoped SAS methods
/// are separate; the production implementation keeps GET bodies streaming.
#[async_trait]
pub trait AzureOrigin: Send + Sync + 'static {
    /// Execute a conditional blob metadata request.
    async fn head(
        &self,
        object: &ObjectId,
        conditions: &[(String, String)],
    ) -> Result<HttpResponse, String>;

    /// Execute a whole or ranged blob GET.
    async fn get(
        &self,
        object: &ObjectId,
        range: Option<(u64, u64)>,
        conditions: &[(String, String)],
    ) -> Result<HttpStreamResponse, String>;

    /// Execute one List Blobs page.
    async fn list(
        &self,
        container: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_results: u32,
    ) -> Result<HttpResponse, String>;

    /// Stream one ordinary Put Blob body exactly once.
    async fn put_body(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
        _body: HttpRequestBody,
        _len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement Put Blob".into(),
        ))
    }

    /// Copy one same-account source blob to a destination.
    async fn copy(
        &self,
        _destination: &ObjectId,
        _source: &ObjectId,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement Copy Blob".into(),
        ))
    }

    /// Execute one bodyless PUT subresource operation.
    async fn put_subresource(
        &self,
        _object: &ObjectId,
        _query: &str,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement blob property mutations".into(),
        ))
    }

    /// Execute one conditional Delete Blob request.
    async fn delete(
        &self,
        _object: &ObjectId,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement Delete Blob".into(),
        ))
    }

    /// Stream one Put Block or Put Block List request exactly once.
    async fn put_block_body(
        &self,
        _object: &ObjectId,
        _query: &str,
        _headers: &[(String, String)],
        _body: HttpRequestBody,
        _len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement block staging".into(),
        ))
    }

    /// Stage one block from a same-account source URL.
    async fn put_block_from_url(
        &self,
        _destination: &ObjectId,
        _source: &ObjectId,
        _query: &str,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        Err(HttpMutationError::BeforeDispatch(
            "Azure origin does not implement Put Block From URL".into(),
        ))
    }

    /// Get one committed or uncommitted block list.
    async fn get_block_list(
        &self,
        _object: &ObjectId,
        _query: &str,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("Azure origin does not implement Get Block List".into())
    }

    async fn sas_object(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &AzureSas,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("Azure origin does not implement SAS requests".into())
    }

    async fn sas_object_stream(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &AzureSas,
        _headers: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        Err("Azure origin does not implement streaming SAS requests".into())
    }

    async fn sas_object_body(
        &self,
        _method: Method,
        _object: &ObjectId,
        _credential: &AzureSas,
        _headers: &[(String, String)],
        _body: HttpRequestBody,
        _len: u64,
    ) -> Result<HttpResponse, String> {
        Err("Azure origin does not implement SAS request bodies".into())
    }

    async fn sas_container(
        &self,
        _method: Method,
        _container: &str,
        _credential: &AzureSas,
        _headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        Err("Azure origin does not implement container SAS requests".into())
    }
}

#[async_trait]
impl AzureOrigin for AzureBackend {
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
        container: &str,
        prefix: &str,
        delimiter: Option<&str>,
        marker: Option<&str>,
        max_results: u32,
    ) -> Result<HttpResponse, String> {
        self.execute_list_raw(container, prefix, delimiter, marker, max_results, &[])
            .await
    }

    async fn put_body(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_put_body_raw(object, headers, body, len).await
    }

    async fn copy(
        &self,
        destination: &ObjectId,
        source: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_copy_raw(destination, source, headers).await
    }

    async fn put_subresource(
        &self,
        object: &ObjectId,
        query: &str,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_put_raw(object, query, headers).await
    }

    async fn delete(
        &self,
        object: &ObjectId,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_delete_raw(object, headers).await
    }

    async fn put_block_body(
        &self,
        object: &ObjectId,
        query: &str,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_put_query_body_raw(object, query, headers, body, len)
            .await
    }

    async fn put_block_from_url(
        &self,
        destination: &ObjectId,
        source: &ObjectId,
        query: &str,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, HttpMutationError> {
        self.execute_copy_query_raw(destination, source, query, headers)
            .await
    }

    async fn get_block_list(
        &self,
        object: &ObjectId,
        query: &str,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_get_query_raw(object, query, headers).await
    }

    async fn sas_object(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &AzureSas,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_sas_raw(method, object, credential, headers)
            .await
    }

    async fn sas_object_stream(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &AzureSas,
        headers: &[(String, String)],
    ) -> Result<HttpStreamResponse, String> {
        self.execute_sas_stream_raw(method, object, credential, headers)
            .await
    }

    async fn sas_object_body(
        &self,
        method: Method,
        object: &ObjectId,
        credential: &AzureSas,
        headers: &[(String, String)],
        body: HttpRequestBody,
        len: u64,
    ) -> Result<HttpResponse, String> {
        self.execute_sas_body_raw(method, object, credential, headers, body, len)
            .await
    }

    async fn sas_container(
        &self,
        method: Method,
        container: &str,
        credential: &AzureSas,
        headers: &[(String, String)],
    ) -> Result<HttpResponse, String> {
        self.execute_sas_container_raw(method, container, credential, headers)
            .await
    }
}
