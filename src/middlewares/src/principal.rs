use actix_web::dev::{Service, ServiceRequest, ServiceResponse, Transform, forward_ready};
use actix_web::{Error, HttpMessage, http};
use chrono::Utc;
use futures::future::LocalBoxFuture;
use rauthy_common::constants::{COOKIE_SESSION, TOKEN_API_KEY};
use rauthy_common::utils::real_ip_from_req;
use rauthy_data::api_cookie::ApiCookie;
use rauthy_data::entity::api_keys::{ApiKey, ApiKeyEntity};
use rauthy_data::entity::principal::Principal;
use rauthy_data::entity::sessions::Session;
use rauthy_data::rauthy_config::RauthyConfig;
use rauthy_error::{ErrorResponse, ErrorResponseType};
use std::future::{Ready, ready};
use std::rc::Rc;
use tracing::{debug, trace};

pub struct RauthyPrincipalMiddleware;

// `S` - type of the next service
// `B` - type of response's body
impl<S, B> Transform<S, ServiceRequest> for RauthyPrincipalMiddleware
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Transform = PrincipalMiddleware<S>;
    type InitError = ();
    type Future = Ready<Result<Self::Transform, Self::InitError>>;

    fn new_transform(&self, service: S) -> Self::Future {
        ready(Ok(PrincipalMiddleware {
            service: Rc::new(service),
        }))
    }
}

pub struct PrincipalMiddleware<S> {
    service: Rc<S>,
}

impl<S, B> Service<ServiceRequest> for PrincipalMiddleware<S>
where
    S: Service<ServiceRequest, Response = ServiceResponse<B>, Error = Error> + 'static,
    S::Future: 'static,
    B: 'static,
{
    type Response = ServiceResponse<B>;
    type Error = Error;
    type Future = LocalBoxFuture<'static, Result<Self::Response, Self::Error>>;

    forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let service = Rc::clone(&self.service);

        Box::pin(async move {
            if req.path().starts_with("/auth/v1/_app/") || req.path() == "/auth/v1/" {
                return service.call(req).await;
            }

            let mut principal = Principal {
                session: None,
                api_key: get_api_key_from_headers(&req).await?,
                roles: vec![],
            };

            if let Some(s) = get_session_from_cookie(&req).await? {
                principal.roles = s.roles_as_vec().unwrap_or_default();
                principal.session = Some(s);
            }

            req.extensions_mut().insert(principal);

            service.call(req).await
        })
    }
}

#[inline(always)]
async fn get_api_key_from_headers(req: &ServiceRequest) -> Result<Option<ApiKey>, ErrorResponse> {
    let headers = req.headers();
    let Some(Ok(auth_header)) = headers.get("Authorization").map(|h| h.to_str()) else {
        return Ok(None);
    };
    let Some((k, v)) = auth_header.split_once(' ') else {
        return Err(ErrorResponse::new(
            ErrorResponseType::BadRequest,
            "Malformed 'Authorization' header",
        ));
    };
    let api_key_value = if k.ne(TOKEN_API_KEY) || k.is_empty() {
        None
    } else {
        Some(v)
    };

    if let Some(api_key_value) = api_key_value
        && let Ok(key) = ApiKeyEntity::api_key_from_token_validated(api_key_value).await
    {
        Ok(Some(key))
    } else {
        Ok(None)
    }
}

#[inline(always)]
async fn get_session_from_cookie(req: &ServiceRequest) -> Result<Option<Session>, ErrorResponse> {
    let Some(session_id) = ApiCookie::from_svc_req(req, COOKIE_SESSION) else {
        return Ok(None);
    };

    // checked in place on the cached bytes: an expired, invalid or foreign session is never
    // decoded into an owned `Session`
    let cached = match Session::find_cached(session_id).await {
        Ok(cached) => cached,
        Err(err) => {
            debug!(?err, "ERROR: Could not lookup the session from the cookie",);
            return Ok(None);
        }
    };
    let view = match cached.view() {
        Ok(view) => view,
        Err(err) => {
            debug!(?err, "ERROR: Could not read the cached session",);
            return Ok(None);
        }
    };

    let remote_ip = if RauthyConfig::get().vars.access.session_validate_ip {
        real_ip_from_req(req).ok()
    } else {
        None
    };
    if !view.is_valid(
        RauthyConfig::get().vars.lifetimes.session_timeout.as_secs() as i64,
        remote_ip,
        req.path(),
    ) {
        trace!("Access to {} with invalid Session", req.path());
        return Ok(None);
    }

    // CSRF before the owned copy: a request without a valid token costs no decode and no write
    if !(req.method() == http::Method::GET
        // || req.method() == http::Method::HEAD
        || is_path_csrf_exception(req.path())
        || view.validate_csrf(req.request()).is_ok())
    {
        return Ok(None);
    }

    // only update the last_seen, if it is older than 10 seconds
    let stale = view.last_seen < Utc::now().timestamp() - 10;
    let mut session = view.to_session();
    if stale {
        session.touch_last_seen().await?;
    }
    Ok(Some(session))
}

// !!! CAUTION !!!
// CSRF MUST BE CHECKED FOR THESE EXCEPTIONS MANUALLY !
#[inline(always)]
fn is_path_csrf_exception(path: &str) -> bool {
    path.ends_with("/webauthn/register/start") || path.ends_with("/webauthn/register/finish")
}
