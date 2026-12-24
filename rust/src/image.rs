//! Fast zero-regex OCI/Docker image reference validator.
//!
//! Matches the grammar enforced by `docker_image.reference.Reference.parse`
//! (Docker distribution reference specification):
//!   [domain "/"] path [":" tag] ["@" digest]
//!
//! Validates purely over ASCII bytes with zero heap allocations.

/// Returns `true` if `image` is a syntactically valid Docker image reference.
pub fn is_valid_docker_image(image: &str) -> bool {
    if image.is_empty() || image.len() > 1024 {
        return false;
    }
    let bytes = image.as_bytes();
    if bytes.iter().any(|&b| b.is_ascii_whitespace() || b.is_ascii_control()) {
        return false;
    }

    // 1. Optional @digest suffix
    let (before_digest, digest_opt) = match image.find('@') {
        Some(idx) => {
            // Only one '@' allowed
            if image[idx + 1..].contains('@') {
                return false;
            }
            (&image[..idx], Some(&image[idx + 1..]))
        }
        None => (image, None),
    };

    if let Some(digest) = digest_opt {
        if !is_valid_digest(digest) {
            return false;
        }
    }

    if before_digest.is_empty() {
        return false;
    }

    // 2. Optional :tag suffix (colon must come AFTER the last '/' so registry:port is not confused with tag)
    let last_slash = before_digest.rfind('/');
    let tag_colon = match before_digest.rfind(':') {
        Some(c) => match last_slash {
            Some(s) if c < s => None,
            _ => Some(c),
        },
        None => None,
    };

    let (name_part, tag_opt) = match tag_colon {
        Some(c) => (&before_digest[..c], Some(&before_digest[c + 1..])),
        None => (before_digest, None),
    };

    if let Some(tag) = tag_opt {
        if !is_valid_tag(tag) {
            return false;
        }
    }

    if name_part.is_empty() || name_part.len() > 255 {
        return false;
    }

    // 3. Split optional domain and repository path
    let (domain_opt, path) = split_domain_and_path(name_part);

    if let Some(domain) = domain_opt {
        if !is_valid_domain(domain) {
            return false;
        }
    }

    is_valid_path(path)
}

fn split_domain_and_path(name: &str) -> (Option<&str>, &str) {
    match name.find('/') {
        None => (None, name),
        Some(slash) => {
            let first = &name[..slash];
            let rest = &name[slash + 1..];
            // Per Docker distribution spec / docker-image-py, first component is a domain
            // if it contains '.', ':', uppercase chars, or equals "localhost".
            if first.contains('.')
                || first.contains(':')
                || first == "localhost"
                || first.bytes().any(|b| b.is_ascii_uppercase())
            {
                (Some(first), rest)
            } else {
                (None, name)
            }
        }
    }
}

fn is_valid_domain(domain: &str) -> bool {
    if domain.is_empty() {
        return false;
    }
    // Handle IPv6 literal [::1]:5000 or host:port
    let (host, port_opt) = if domain.starts_with('[') {
        match domain.find(']') {
            Some(end) => {
                let h = &domain[1..end];
                let after = &domain[end + 1..];
                if after.is_empty() {
                    (h, None)
                } else if let Some(p) = after.strip_prefix(':') {
                    (h, Some(p))
                } else {
                    return false;
                }
            }
            None => return false,
        }
    } else if let Some(colon) = domain.rfind(':') {
        // Ensure no extra colons
        if domain[..colon].contains(':') {
            return false;
        }
        (&domain[..colon], Some(&domain[colon + 1..]))
    } else {
        (domain, None)
    };

    if let Some(port) = port_opt {
        if port.is_empty() || port.len() > 5 || !port.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
    }

    if host.is_empty() {
        return false;
    }

    if domain.starts_with('[') {
        // Basic IPv6 chars
        return host.bytes().all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.');
    }

    for label in host.split('.') {
        if label.is_empty() {
            return false;
        }
        let b = label.as_bytes();
        if !b[0].is_ascii_alphanumeric() || !b[b.len() - 1].is_ascii_alphanumeric() {
            return false;
        }
        if !b.iter().all(|&c| c.is_ascii_alphanumeric() || c == b'-') {
            return false;
        }
    }
    true
}

fn is_valid_path(path: &str) -> bool {
    if path.is_empty() {
        return false;
    }
    for component in path.split('/') {
        if !is_valid_path_component(component) {
            return false;
        }
    }
    true
}

/// Path component grammar: `[a-z0-9]+(?:(?:(?:[._]|__|[-]*)[a-z0-9]+)+)?`
fn is_valid_path_component(comp: &str) -> bool {
    let b = comp.as_bytes();
    if b.is_empty() {
        return false;
    }
    if !is_lower_alnum(b[0]) || !is_lower_alnum(b[b.len() - 1]) {
        return false;
    }
    let mut i = 0;
    while i < b.len() {
        if is_lower_alnum(b[i]) {
            i += 1;
            continue;
        }
        match b[i] {
            b'.' => {
                // Single dot, must be followed by alnum
                if i + 1 >= b.len() || !is_lower_alnum(b[i + 1]) {
                    return false;
                }
                i += 1;
            }
            b'_' => {
                // One or two underscores, followed by alnum
                if i + 1 < b.len() && b[i + 1] == b'_' {
                    if i + 2 >= b.len() || !is_lower_alnum(b[i + 2]) {
                        return false;
                    }
                    i += 2;
                } else {
                    if i + 1 >= b.len() || !is_lower_alnum(b[i + 1]) {
                        return false;
                    }
                    i += 1;
                }
            }
            b'-' => {
                // One or more hyphens, followed by alnum
                while i < b.len() && b[i] == b'-' {
                    i += 1;
                }
                if i >= b.len() || !is_lower_alnum(b[i]) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

#[inline]
fn is_lower_alnum(c: u8) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}

/// Tag grammar: `[\w][\w.-]{0,127}`
fn is_valid_tag(tag: &str) -> bool {
    let b = tag.as_bytes();
    if b.is_empty() || b.len() > 128 {
        return false;
    }
    if !(b[0].is_ascii_alphanumeric() || b[0] == b'_') {
        return false;
    }
    b.iter()
        .all(|&c| c.is_ascii_alphanumeric() || c == b'_' || c == b'.' || c == b'-')
}

/// Digest grammar: `[A-Za-z][A-Za-z0-9]*(?:[-_+.][A-Za-z][A-Za-z0-9]*)*:[0-9a-fA-F]{32,}`
fn is_valid_digest(digest: &str) -> bool {
    let Some(colon) = digest.find(':') else {
        return false;
    };
    let algo = &digest[..colon];
    let hex = &digest[colon + 1..];
    if algo.is_empty() || hex.len() < 32 {
        return false;
    }
    if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return false;
    }
    let ab = algo.as_bytes();
    if !ab[0].is_ascii_alphabetic() {
        return false;
    }
    ab.iter().all(|&c| {
        c.is_ascii_alphanumeric() || c == b'-' || c == b'_' || c == b'+' || c == b'.'
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_images() {
        for img in [
            "ubuntu",
            "ubuntu:22.04",
            "origin:v1",
            "config:latest",
            "img:v1",
            "my-registry/my-dagster-image:latest",
            "registry.example.com:5000/example-job-v2:abc1234",
            "registry.example.com:5000/base/python:3.13-slim-bookworm",
            "localhost:5000/foo/bar_baz__qux:1.0.0-rc.1",
            "ghcr.io/org/repo@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            "registry.io/app:v1@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        ] {
            assert!(is_valid_docker_image(img), "expected valid: {img}");
        }
    }

    #[test]
    fn invalid_images() {
        for img in [
            "",
            "INVALID:::image",
            "UPPERCASE:tag",
            "repo/UPPER:tag",
            "repo:tag:extra",
            "repo/.bad:tag",
            "repo/bad___three:tag",
            "repo:.badtag",
            "repo@sha256:short",
            "repo with spaces:v1",
            ":v1",
            "repo:",
        ] {
            assert!(!is_valid_docker_image(img), "expected invalid: {img}");
        }
    }
}
