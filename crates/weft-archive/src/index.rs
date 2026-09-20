use crate::*;
use rc_zip::parse::Entry;
use std::cmp::Ordering;
use weft_media::{Representation, ResourceLease, SourceDescriptor, SourceIdentity};

pub(crate) enum Locator {
    Zip(Entry),
    #[cfg(all(feature = "native-libarchive", unix))]
    Native,
}

pub(crate) struct IndexedPage {
    pub info: PageInfo,
    pub locator: Locator,
}

pub(crate) struct Index {
    // Release metadata before returning its reservation.
    pub pages: Vec<IndexedPage>,
    pub info: ArchiveInfo,
    pub _lease: ResourceLease,
}

impl Index {
    pub fn finish(mut self) -> ArchiveResult<Self> {
        if self.pages.is_empty() {
            return Err(ArchiveError::NoPages);
        }
        self.pages.sort_unstable_by(|a, b| {
            natural_cmp(&a.info.name, &b.info.name)
                .then_with(|| a.info.name.cmp(&b.info.name))
                .then_with(|| a.info.id.entry.cmp(&b.info.id.entry))
        });
        self.info.page_count = self.pages.len() as u32;
        self.info.skipped_entries = self.info.entry_count - self.info.page_count;
        self._lease.finish()?;
        Ok(self)
    }

    pub fn page(&self, cursor: Option<PageCursor>, limit: usize) -> ArchiveResult<IndexPage> {
        if limit == 0 || limit > MAX_INDEX_PAGE {
            return Err(ArchiveError::InvalidInput);
        }
        let start = if let Some(cursor) = cursor {
            if cursor.archive_key != self.info.archive_key
                || cursor.next as usize > self.pages.len()
            {
                return Err(ArchiveError::InvalidInput);
            }
            cursor.next as usize
        } else {
            0
        };
        let end = (start + limit).min(self.pages.len());
        Ok(IndexPage {
            pages: self.pages[start..end]
                .iter()
                .map(|p| p.info.clone())
                .collect(),
            next: (end < self.pages.len()).then(|| PageCursor {
                archive_key: self.info.archive_key.clone(),
                next: end as u32,
            }),
        })
    }
}

pub(crate) fn archive_key(source: &SourceDescriptor) -> String {
    fn identity(h: &mut blake3::Hasher, value: &SourceIdentity) {
        let fields = match value {
            SourceIdentity::Cas { hash } => ["cas", hash.as_str(), ""],
            SourceIdentity::Versioned { source_id, version } => ["versioned", source_id, version],
        };
        for field in fields {
            h.update(&(field.len() as u64).to_le_bytes());
            h.update(field.as_bytes());
        }
    }
    let mut h = blake3::Hasher::new();
    h.update(b"weft-archive-page-v1\0");
    identity(&mut h, &source.identity);
    h.update(&source.size.to_le_bytes());
    match &source.representation {
        Representation::Original => {
            h.update(b"original");
        }
        Representation::Remux { original } => {
            h.update(b"remux");
            identity(&mut h, original);
        }
        Representation::Proxy { original } => {
            h.update(b"proxy");
            identity(&mut h, original);
        }
        Representation::Preview { original } => {
            h.update(b"preview");
            identity(&mut h, original);
        }
    }
    h.finalize().to_hex().to_string()
}

pub(crate) fn image_name(name: &str) -> bool {
    // Names are display metadata only; never create/extract filesystem paths.
    if name.is_empty()
        || name.starts_with('/')
        || name.contains('\\')
        || name.chars().any(char::is_control)
        || name
            .split('/')
            .any(|part| part == ".." || part.contains(':'))
        || name
            .split('/')
            .any(|part| part == "__MACOSX" || part.starts_with("._"))
    {
        return false;
    }
    name.rsplit_once('.').is_some_and(|(_, ext)| {
        [
            "jpg", "jpeg", "png", "gif", "webp", "bmp", "tif", "tiff", "avif", "heic", "heif",
            "jxl",
        ]
        .iter()
        .any(|allowed| ext.eq_ignore_ascii_case(allowed))
    })
}

/// Compare ASCII digit runs by magnitude without integer conversion/overflow.
/// Other Unicode bytes retain deterministic UTF-8 order; no locale dependency.
pub(crate) fn natural_cmp(left: &str, right: &str) -> Ordering {
    let (mut a, mut b) = (left.as_bytes(), right.as_bytes());
    while !a.is_empty() && !b.is_empty() {
        if a[0].is_ascii_digit() && b[0].is_ascii_digit() {
            let na = a
                .iter()
                .position(|c| !c.is_ascii_digit())
                .unwrap_or(a.len());
            let nb = b
                .iter()
                .position(|c| !c.is_ascii_digit())
                .unwrap_or(b.len());
            let az = a[..na].iter().position(|c| *c != b'0').unwrap_or(na);
            let bz = b[..nb].iter().position(|c| *c != b'0').unwrap_or(nb);
            let cmp = (na - az)
                .cmp(&(nb - bz))
                .then_with(|| a[az..na].cmp(&b[bz..nb]));
            if cmp != Ordering::Equal {
                return cmp;
            }
            a = &a[na..];
            b = &b[nb..];
        } else {
            let cmp = a[0].to_ascii_lowercase().cmp(&b[0].to_ascii_lowercase());
            if cmp != Ordering::Equal {
                return cmp;
            }
            a = &a[1..];
            b = &b[1..];
        }
    }
    a.len().cmp(&b.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digit_magnitude_has_no_integer_overflow_and_ties_are_explicit() {
        assert_eq!(natural_cmp("page-2.png", "page-10.png"), Ordering::Less);
        assert_eq!(natural_cmp("PAGE-002.png", "page-2.png"), Ordering::Equal);
        assert_eq!(natural_cmp("0.png", "000.png"), Ordering::Equal);
        assert_eq!(
            natural_cmp(
                &format!("{}.png", "9".repeat(80)),
                &format!("1{}.png", "0".repeat(80))
            ),
            Ordering::Less
        );
        assert_eq!(
            natural_cmp("chapter2/page3.png", "chapter2/page20.png"),
            Ordering::Less
        );
    }
}
