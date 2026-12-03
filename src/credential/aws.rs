use super::AuthFailure;
use aws_credential_types::Credentials as AwsCredentials;
use aws_sigv4::{
    http_request::{self, SignableBody, SignableRequest, SigningSettings},
    sign::v4,
};
use reqwest::{
    Request,
    header::{HeaderName, HeaderValue},
};
use std::time::SystemTime;
pub(super) fn sign_aws(
    request: &mut Request,
    access: &str,
    secret: &str,
    session: &Option<String>,
    region: &str,
    service: &str,
    time: SystemTime,
) -> Result<(), AuthFailure> {
    let identity = AwsCredentials::new(
        access.to_owned(),
        secret.to_owned(),
        session.clone(),
        None,
        "sluice",
    )
    .into();
    let mut settings = SigningSettings::default();
    if service == "s3" {
        settings.percent_encoding_mode = http_request::PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = http_request::UriPathNormalizationMode::Disabled;
        settings.payload_checksum_kind = http_request::PayloadChecksumKind::XAmzSha256;
    }
    let params = v4::SigningParams::builder()
        .identity(&identity)
        .region(region)
        .name(service)
        .time(time)
        .settings(settings)
        .build()
        .map_err(|_| AuthFailure::Rejected)?
        .into();
    let body = match request.body() {
        Some(body) => body.as_bytes().ok_or(AuthFailure::Rejected)?,
        None => &[],
    };
    let headers = request
        .headers()
        .iter()
        .map(|(name, value)| value.to_str().map(|v| (name.as_str(), v)))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| AuthFailure::Rejected)?;
    let signable = SignableRequest::new(
        request.method().as_str(),
        request.url().as_str(),
        headers.into_iter(),
        SignableBody::Bytes(body),
    )
    .map_err(|_| AuthFailure::Rejected)?;
    let (instructions, _) = http_request::sign(signable, &params)
        .map_err(|_| AuthFailure::Rejected)?
        .into_parts();
    if !instructions.params().is_empty() {
        return Err(AuthFailure::Rejected);
    }
    for (name, value) in instructions.headers() {
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| AuthFailure::Rejected)?;
        let mut value = HeaderValue::from_str(value).map_err(|_| AuthFailure::Rejected)?;
        value.set_sensitive(true);
        request.headers_mut().insert(name, value);
    }
    Ok(())
}
