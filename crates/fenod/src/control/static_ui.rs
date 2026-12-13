use axum::{
    body::Body,
    http::{HeaderMap, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
};

include!(concat!(env!("OUT_DIR"), "/assets.rs"));

const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self' data:; connect-src 'self'; frame-ancestors 'none'";

fn encodings(value: &str) -> Vec<(&'static str, &'static str)> {
    let mut choices = Vec::new();
    for (encoding, suffix) in [("br", ".br"), ("gzip", ".gz")] {
        for item in value.split(',') {
            let mut parts = item.trim().split(';');
            if parts
                .next()
                .is_some_and(|s| s.trim().eq_ignore_ascii_case(encoding))
            {
                let q = parts.next().map_or(1., |param| {
                    param
                        .trim()
                        .strip_prefix("q=")
                        .and_then(|v| v.parse::<f32>().ok())
                        .unwrap_or(0.)
                });
                if q > 0. && q <= 1. {
                    choices.push((q, encoding, suffix));
                }
                break;
            }
        }
    }
    choices.sort_by(|a, b| b.0.total_cmp(&a.0));
    choices.into_iter().map(|(_, e, s)| (e, s)).collect()
}

pub(super) async fn fallback(method: Method, uri: Uri, headers: HeaderMap) -> Response {
    let path = uri.path().trim_start_matches('/');
    if !matches!(method, Method::GET | Method::HEAD)
        || path == "v1"
        || path.starts_with("v1/")
        || path.contains('\\')
        || path.split('/').any(|s| s == ".." || s == ".")
        || path.ends_with(".br")
        || path.ends_with(".gz")
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    let name = if path.is_empty() { "index.html" } else { path };
    let (name, mut asset) = match Assets::get(name) {
        Some(asset) => (name, asset),
        None if !path.starts_with("assets/")
            && !path.rsplit('/').next().unwrap_or("").contains('.') =>
        {
            let Some(index) = Assets::get("index.html") else {
                return StatusCode::NOT_FOUND.into_response();
            };
            ("index.html", index)
        }
        None => return StatusCode::NOT_FOUND.into_response(),
    };
    let cache = if name.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, asset.metadata.mimetype())
        .header(header::CONTENT_SECURITY_POLICY, CSP)
        .header(header::X_FRAME_OPTIONS, "DENY")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CACHE_CONTROL, cache)
        .header(header::VARY, "Accept-Encoding");
    if let Some(accept) = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|h| h.to_str().ok())
    {
        for (encoding, suffix) in encodings(accept) {
            if let Some(compressed) = Assets::get(&format!("{name}{suffix}")) {
                response = response.header(header::CONTENT_ENCODING, encoding);
                asset = compressed;
                break;
            }
        }
    }
    response
        .header(header::CONTENT_LENGTH, asset.data.len())
        .body(if method == Method::HEAD {
            Body::empty()
        } else {
            Body::from(asset.data)
        })
        .expect("static response headers")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn history_routes_are_protected_and_do_not_mask_missing_resources() {
        for path in ["/", "/runs/01ABC", "/settings/tokens"] {
            let res = fallback(Method::GET, path.parse().unwrap(), HeaderMap::new()).await;
            assert_eq!(res.status(), StatusCode::OK);
            assert_eq!(res.headers()[header::CONTENT_SECURITY_POLICY], CSP);
            assert_eq!(res.headers()[header::CACHE_CONTROL], "no-cache");
        }
        for path in ["/v1/missing", "/assets/missing.js", "/../index.html"] {
            let res = fallback(Method::GET, path.parse().unwrap(), HeaderMap::new()).await;
            assert_eq!(res.status(), StatusCode::NOT_FOUND);
        }
        assert_eq!(encodings("br;q=0, gzip"), vec![("gzip", ".gz")]);
        assert_eq!(encodings("br;q=0.3, gzip;q=0.7")[0].0, "gzip");
    }
}
