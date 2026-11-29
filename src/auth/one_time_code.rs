//! Short codes a person reads on one screen and types on another: a password
//! reset code and the first account's set-up code. Both are 12 characters in
//! three groups of four (`XXXX-XXXX-XXXX`).
use std::fmt;

use rand::{Rng, rngs::OsRng};
use zeroize::Zeroizing;

/// Crockford's base 32 without 0 and 1, so no O, I, L or U either: no two
/// characters can be mistaken for each other when read aloud or copied.
pub const ALPHABET: &[u8] = b"23456789ABCDEFGHJKMNPQRSTVWXYZ";
pub const CODE_LENGTH: usize = 12;
const GROUP_LENGTH: usize = 4;

#[derive(Clone, PartialEq, Eq)]
pub struct OneTimeCode(Zeroizing<String>);

impl OneTimeCode {
    pub fn generate() -> Self {
        let mut rng = OsRng;
        let code = (0..CODE_LENGTH)
            .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
            .collect::<String>();
        Self(Zeroizing::new(code))
    }

    /// Reads a code as a person typed it: letters in either case, with or
    /// without the dashes or spaces. Anything else is not a code.
    pub fn parse(typed: &str) -> Option<Self> {
        let mut normalized = String::with_capacity(CODE_LENGTH);
        for character in typed.chars() {
            if character == '-' || character.is_whitespace() {
                continue;
            }
            let upper = character.to_ascii_uppercase();
            if !upper.is_ascii() || !ALPHABET.contains(&(upper as u8)) {
                return None;
            }
            if normalized.len() == CODE_LENGTH {
                return None;
            }
            normalized.push(upper);
        }
        (normalized.len() == CODE_LENGTH).then(|| Self(Zeroizing::new(normalized)))
    }

    /// The twelve characters alone, as fingerprints are made of them.
    pub fn normalized(&self) -> &str {
        &self.0
    }

    /// The form a person reads: `XXXX-XXXX-XXXX`.
    pub fn display(&self) -> String {
        self.0
            .as_bytes()
            .chunks(GROUP_LENGTH)
            .map(|group| String::from_utf8_lossy(group).into_owned())
            .collect::<Vec<_>>()
            .join("-")
    }
}

impl fmt::Debug for OneTimeCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OneTimeCode([REDACTED])")
    }
}

/// Compares two fingerprints without stopping at the first difference.
pub(crate) fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let difference = left
        .iter()
        .zip(right)
        .fold(0u8, |difference, (left, right)| difference | (left ^ right));
    std::hint::black_box(difference) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_code_form(code: &str) {
        let groups = code.split('-').collect::<Vec<_>>();
        assert_eq!(groups.len(), 3, "three groups: {}", groups.len());
        for group in groups {
            assert_eq!(group.len(), 4);
            assert!(group.bytes().all(|byte| ALPHABET.contains(&byte)));
        }
    }

    #[test]
    fn one_time_code_has_no_look_alikes_and_reads_what_a_person_types() {
        for look_alike in b"0O1ILU" {
            assert!(!ALPHABET.contains(look_alike));
        }
        let mut seen = std::collections::HashSet::new();
        for _ in 0..200 {
            let code = OneTimeCode::generate();
            assert_code_form(&code.display());
            assert_eq!(code.normalized().len(), CODE_LENGTH);
            seen.insert(code.normalized().to_string());
            let typed_lower = code.display().to_lowercase();
            assert_eq!(OneTimeCode::parse(&typed_lower).as_ref(), Some(&code));
            let typed_spaces = format!(" {} ", code.display().replace('-', " "));
            assert_eq!(OneTimeCode::parse(&typed_spaces).as_ref(), Some(&code));
            assert_eq!(OneTimeCode::parse(code.normalized()).as_ref(), Some(&code));
            assert!(!format!("{code:?}").contains(code.normalized()));
        }
        assert_eq!(seen.len(), 200);
        for not_a_code in [
            "",
            "ABCD-EFGH-JKM",
            "ABCD-EFGH-JKMNP",
            "ABCD-EFGH-JKM0",
            "ABCD-EFGH-JKMO",
            "ABCD_EFGH_JKMN",
            "ÄBCD-EFGH-JKMN",
        ] {
            assert!(OneTimeCode::parse(not_a_code).is_none(), "{not_a_code}");
        }
    }

    #[test]
    fn one_time_code_fingerprints_compare_whole() {
        assert!(constant_time_eq(b"same-value", b"same-value"));
        assert!(!constant_time_eq(b"same-value", b"same-valuf"));
        assert!(!constant_time_eq(b"short", b"shorter"));
    }
}
