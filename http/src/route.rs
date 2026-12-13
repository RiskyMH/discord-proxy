//! Route helpers: endpoint path extraction and metric-safe normalisation.
//!
//! [`endpoint_path`] produces the path format expected by
//! [`twilight_http_ratelimiting::Endpoint`] (no leading slash, no `api/`
//! prefix, no API version segment). [`normalize_route`] produces a bounded
//! label for metrics by replacing numeric (snowflake) segments with a
//! placeholder.

/// True for a Discord snowflake segment (all ASCII digits, non-empty).
fn is_id(segment: &str) -> bool {
    !segment.is_empty() && segment.bytes().all(|b| b.is_ascii_digit())
}

/// True for an API version segment such as `v10` (`v` followed by ASCII digits).
pub(crate) fn is_version_segment(s: &str) -> bool {
    s.starts_with('v') && s.len() > 1 && s[1..].bytes().all(|b| b.is_ascii_digit())
}

/// Extracts the Discord API route used for rate-limit bucket scheduling.
///
/// Buckets are keyed by endpoint, so transport-only parts of the request
/// target must not split one endpoint's state into several. Callers supply
/// `Uri::path()`, which never carries a query or fragment.
pub fn endpoint_path(path: &str) -> &str {
    let path = path.trim_start_matches('/');
    let path_after_api = path.trim_prefix("api/");
    match path_after_api.split_once('/') {
        Some((segment, rest)) if is_version_segment(segment) => rest,
        _ => path_after_api,
    }
}

/// Normalises a route for use as a metric label.
///
/// The result always starts with `/`. Callers in `proxy.rs` pass the
/// [`endpoint_path`]-stripped route (`channels/123/messages`, no leading `/`,
/// no `api/` or `vN` version segment), so labels read `/channels/{id}/messages`
/// — not `/api/v10/channels/...`. This helper itself does no `api`/version
/// stripping; it only masks segments and leading/trailing slashes.
///
/// Two kinds of segment are rewritten so label cardinality stays bounded by
/// the number of distinct Discord routes rather than by the number of
/// channels, guilds, webhooks, and interactions in flight:
///
/// - Numeric segments (snowflake IDs) become `{id}`.
/// - Secret tokens become `{token}`. Discord puts these in the path:
///   `POST /webhooks/{id}/{token}` and `POST /interactions/{id}/{token}/callback`.
///   Leaving them in would leak a credential into the metrics backend and
///   grow without bound, since every webhook and interaction has its own.
/// - Opaque codes become `{code}`: `/invites/{code}`,
///   `/guilds/templates/{code}` (create-guild), and
///   `/guilds/{guild.id}/templates/{template.code}` (get/patch/delete). These
///   are alphanumeric, so the numeric rule alone would produce one metric
///   label per invite/template — unbounded.
///
/// Everything else is a static route part (`@me`, `messages`, `reactions`)
/// and is shared across all callers. New Discord routes need no changes here.
#[cfg(test)]
pub fn normalize_route(path: &str) -> String {
    let mut out = String::with_capacity(path.len() + 2);
    normalize_route_into(&mut out, path);
    out
}

/// Appends the normalised route into `out`, which must be empty. The request
/// path reuses one cleared thread-local buffer instead of allocating a fresh
/// `String` per request; other callers use [`normalize_route`].
pub(crate) fn normalize_route_into(out: &mut String, path: &str) {
    // Single pass, no intermediate allocation: write segments straight into
    // the output. A token is the segment two positions after a secret-bearing
    // prefix; keeping the previous two segments is enough to detect it, so
    // there is no need for a Vec<String> of intermediate segments.
    out.push('/');
    let mut prev2: Option<&str> = None;
    let mut prev1: Option<&str> = None;
    let mut masked_token = false;
    let mut first = true;

    for segment in path.split('/') {
        if segment.is_empty() {
            continue;
        }
        if !first {
            out.push('/');
        }
        first = false;

        let segment_is_id = is_id(segment);
        let token_position = !masked_token
            && !segment.is_empty()
            && prev2.is_some_and(|s| matches!(s, "webhooks" | "interactions"))
            && prev1.is_some_and(is_id)
            && !segment_is_id;
        // Template codes appear in two shapes: the create-guild form
        // (`guilds/templates/{code}`, prev2 == "guilds") and the real guild-
        // scoped forms (`guilds/{guild.id}/templates/{template.code}`, where
        // prev2 is a snowflake). Both must collapse to `{code}` or every
        // template yields its own series. The token rule above never applies
        // here (templates are not secret-bearing prefixes).
        let code_position = !segment.is_empty()
            && (prev1 == Some("invites")
                || (prev1 == Some("templates")
                    && (prev2 == Some("guilds") || prev2.is_some_and(is_id))));
        // Custom emoji names (`party:123`) and unicode percent-encodings are
        // user-chosen and unbounded — mask them just like invite codes.
        let emoji_position = !segment.is_empty() && prev1 == Some("reactions");

        if token_position {
            masked_token = true;
            out.push_str("{token}");
        } else if emoji_position {
            out.push_str("{emoji}");
        } else if code_position {
            out.push_str("{code}");
        } else if segment_is_id {
            out.push_str("{id}");
        } else {
            out.push_str(segment);
        }

        prev2 = prev1;
        prev1 = Some(segment);
    }
}

#[cfg(test)]
mod tests {
    use super::{endpoint_path, normalize_route};

    #[test]
    fn endpoint_path_strips_api_prefix_and_version() {
        assert_eq!(
            endpoint_path("/api/v10/channels/123/messages"),
            "channels/123/messages"
        );
        assert_eq!(
            endpoint_path("api/v10/channels/123/messages"),
            "channels/123/messages"
        );
        assert_eq!(
            endpoint_path("/v10/channels/123/messages"),
            "channels/123/messages"
        );
        assert_eq!(endpoint_path("/api/channels/123"), "channels/123");
        assert_eq!(endpoint_path("/channels/123"), "channels/123");
        assert_eq!(endpoint_path("/api/v10"), "v10");
        assert_eq!(endpoint_path("/api"), "api");
        assert_eq!(endpoint_path("/"), "");

        // Only a real version segment is dropped.
        assert_eq!(endpoint_path("/api/vxy/foo"), "vxy/foo");
        assert_eq!(endpoint_path("/api/v/foo"), "v/foo");
    }

    #[test]
    fn normalize_route_masks_credentials() {
        // Webhook and interaction tokens are credentials embedded in the path.
        assert_eq!(
            normalize_route("webhooks/123/MTIzNDU2Nzg5MDEyMzQ1Njc4.GsBcVa"),
            "/webhooks/{id}/{token}"
        );
        // Callers pass `Uri::path()`, which never includes a query.
        assert_eq!(
            normalize_route("webhooks/123/secret-token?token=leak"),
            "/webhooks/{id}/{token}"
        );
        assert_eq!(
            normalize_route("webhooks/123/MTIzNDU2.GsBcVa/messages"),
            "/webhooks/{id}/{token}/messages"
        );
        // Fetching webhook metadata carries no token.
        assert_eq!(normalize_route("webhooks/123"), "/webhooks/{id}");
        assert_eq!(
            normalize_route("interactions/456/some-token/callback"),
            "/interactions/{id}/{token}/callback"
        );
    }

    #[test]
    fn normalize_route_bounded_cardinality() {
        assert_eq!(
            normalize_route("channels/123/messages"),
            "/channels/{id}/messages"
        );
        assert_eq!(
            normalize_route("channels/123/messages/456"),
            "/channels/{id}/messages/{id}"
        );
        assert_eq!(normalize_route("guilds/123"), "/guilds/{id}");
        assert_eq!(normalize_route("applications/@me"), "/applications/@me");
        assert_eq!(normalize_route("/"), "/");
        assert_eq!(normalize_route("/channels/abc"), "/channels/abc");

        // Opaque invite codes are alphanumeric; one label per code would be
        // unbounded.
        assert_eq!(normalize_route("invites/riskys"), "/invites/{code}");
        assert_eq!(
            normalize_route("invites/Discord-Event-abc123"),
            "/invites/{code}"
        );
    }

    #[test]
    fn normalize_route_masks_guild_template_codes() {
        // Create-guild form.
        assert_eq!(
            normalize_route("guilds/templates/abcXYZ123"),
            "/guilds/templates/{code}"
        );

        // Guild-scoped forms; all three HTTP methods share one template.
        for code in ["aBc123", "Another-Code_456", "xyz"] {
            assert_eq!(
                normalize_route(&format!("guilds/123456789012345678/templates/{code}")),
                "/guilds/{id}/templates/{code}",
                "template code {code} must be masked"
            );
        }

        // Only the segment directly after `templates` is masked.
        assert_eq!(
            normalize_route("guilds/123/members/456"),
            "/guilds/{id}/members/{id}"
        );
    }

    #[test]
    fn normalize_route_keeps_non_secret_segments_after_ids() {
        // Only secret-bearing prefixes are masked; ordinary routes survive.
        assert_eq!(
            normalize_route("channels/1/messages/2/reactions/3/@me"),
            "/channels/{id}/messages/{id}/reactions/{emoji}/@me"
        );
        assert_eq!(
            normalize_route("channels/1/messages/2/reactions/party:123456789/@me"),
            "/channels/{id}/messages/{id}/reactions/{emoji}/@me"
        );
        assert_eq!(
            normalize_route("channels/1/messages/2/reactions/%F0%9F%98%80"),
            "/channels/{id}/messages/{id}/reactions/{emoji}"
        );
        assert_eq!(
            normalize_route("guilds/1/members/2"),
            "/guilds/{id}/members/{id}"
        );
        assert_eq!(
            normalize_route("channels/1/messages/2/crosspost"),
            "/channels/{id}/messages/{id}/crosspost"
        );
    }
}
