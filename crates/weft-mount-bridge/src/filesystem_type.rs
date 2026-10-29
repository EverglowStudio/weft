use crate::{MountError, Result};

/// Explicit local FSKit package type and resource scheme, never inferred from
/// an untrusted resource URL. Darwin reserves 16 bytes including the NUL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSystemType(String);

impl FileSystemType {
    pub fn parse(value: String) -> Result<Self> {
        if value.len() > 15
            || !value
                .as_bytes()
                .first()
                .is_some_and(|byte| byte.is_ascii_lowercase())
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        {
            return Err(MountError::invalid("invalid filesystem type"));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filesystem_type_fits_native_name_and_resource_scheme() {
        for value in ["weftfs", "weftvq3", "a", "abcdefghijklmno"] {
            assert_eq!(FileSystemType::parse(value.into()).unwrap().as_str(), value);
        }
        for value in [
            "",
            "Weftvq3",
            "3weft",
            "abcdefghijklmnop",
            "weft-vq3",
            "weft_vq3",
            "weft.vq3",
            "weftvq3/",
            "weftvq3:",
            "weftvq3\0",
            "weftvq3\n",
            "wëft",
        ] {
            assert!(
                matches!(
                    FileSystemType::parse(value.into()),
                    Err(MountError::Failure {
                        code: crate::FailureCode::InvalidArgument,
                        ..
                    })
                ),
                "{value:?}"
            );
        }
    }
}
