use serde::{Deserialize, Serialize};

use crate::http::error::{ApiError, ApiResult};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RestrictionInput {
    pub preset: String,
    pub max_rating: Option<String>,
    #[serde(default)]
    pub blocked_labels: Vec<String>,
    #[serde(default)]
    pub allowed_labels: Vec<String>,
    #[serde(default)]
    pub allow_unrated: bool,
}

impl RestrictionInput {
    pub(crate) fn unrestricted() -> Self {
        Self {
            preset: "none".into(),
            max_rating: None,
            blocked_labels: Vec::new(),
            allowed_labels: Vec::new(),
            allow_unrated: true,
        }
    }

    pub(crate) fn normalize(mut self) -> ApiResult<Self> {
        match self.preset.as_str() {
            "none"
                if self.max_rating.is_none()
                    && self.blocked_labels.is_empty()
                    && self.allowed_labels.is_empty() =>
            {
                self.allow_unrated = true;
            }
            "kids"
                if matches!(
                    self.max_rating.as_deref(),
                    None | Some("younger_kid" | "older_kid")
                ) =>
            {
                self.max_rating.get_or_insert_with(|| "younger_kid".into());
            }
            "teen" if matches!(self.max_rating.as_deref(), None | Some("teen")) => {
                self.max_rating = Some("teen".into());
            }
            "custom"
                if self
                    .max_rating
                    .as_deref()
                    .is_none_or(|value| ceiling(value).is_some()) => {}
            _ => {
                return Err(ApiError::bad_request(
                    "invalid parental restriction preset or rating ceiling",
                ));
            }
        }
        self.blocked_labels = labels(self.blocked_labels)?;
        self.allowed_labels = labels(self.allowed_labels)?;
        Ok(self)
    }

    pub(crate) fn restricts_folders(&self) -> bool {
        self.max_rating.is_some()
            || !self.allow_unrated
            || !self.allowed_labels.is_empty()
            || !self.blocked_labels.is_empty()
    }

    pub(super) fn sql(&self, episode: bool, bind: &mut impl FnMut(String) -> String) -> String {
        let labels_for_item = if episode {
            "((labels.item_type='episode' AND labels.item_id=scope_item.id)
               OR (labels.item_type='series' AND labels.item_id=scope_item.series_id))"
        } else {
            "labels.item_type='movie' AND labels.item_id=scope_item.id"
        };
        let mut restrictions = Vec::new();
        for (labels, negation) in [(&self.allowed_labels, ""), (&self.blocked_labels, "NOT ")] {
            if labels.is_empty() {
                continue;
            }
            let parameters = labels
                .iter()
                .cloned()
                .map(&mut *bind)
                .collect::<Vec<_>>()
                .join(",");
            restrictions.push(format!(
                "{negation}EXISTS (
                 SELECT 1 FROM family_media_labels labels WHERE {labels_for_item}
                 AND labels.name_key IN ({parameters}))"
            ));
        }
        let rating = if episode {
            // UNION ALL keeps the explicit episode row first even when it records
            // an unknown rating. A series annotation is a separate, opt-in fallback.
            "(SELECT rating_level FROM (
                  SELECT rating_level, 0 AS fallback FROM family_media_ratings
                   WHERE item_type='episode' AND item_id=scope_item.id
                  UNION ALL
                  SELECT rating_level, 1 AS fallback FROM family_media_ratings
                   WHERE item_type='series' AND item_id=scope_item.series_id AND applies_to_episodes=1
              ) effective_rating ORDER BY fallback LIMIT 1)"
        } else {
            "(SELECT rating_level FROM family_media_ratings WHERE item_type='movie' AND item_id=scope_item.id)"
        };
        if let Some(limit) = self.max_rating.as_deref().and_then(ceiling) {
            // A very high substitute excludes null ratings from any ceiling. A
            // negative substitute deliberately includes them when allowed.
            let unknown = if self.allow_unrated { -1 } else { 5 };
            restrictions.push(format!("COALESCE({rating}, {unknown}) <= {limit}"));
        } else if !self.allow_unrated {
            restrictions.push(format!("{rating} IS NOT NULL"));
        }
        if restrictions.is_empty() {
            "TRUE".into()
        } else {
            restrictions.join(" AND ")
        }
    }
}

fn labels(values: Vec<String>) -> ApiResult<Vec<String>> {
    if values.len() > 32 {
        return Err(ApiError::bad_request(
            "at most 32 labels can be used in each restriction list",
        ));
    }
    let mut keys = values
        .iter()
        .map(|value| normalize_label(value).map(|(_, key)| key))
        .collect::<ApiResult<Vec<_>>>()?;
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

pub(crate) fn normalize_label(label: &str) -> ApiResult<(&str, String)> {
    let label = label.trim();
    if label.is_empty() || label.len() > 128 || label.chars().any(char::is_control) {
        return Err(ApiError::bad_request(
            "labels must have 1 to 128 printable bytes",
        ));
    }
    Ok((label, label.to_lowercase()))
}

fn ceiling(value: &str) -> Option<i64> {
    Some(match value {
        "younger_kid" => 0,
        "older_kid" => 1,
        "teen" => 2,
        "adult" => 3,
        "mature" => 4,
        _ => return None,
    })
}

pub(crate) fn rating_level(system: &str, code: &str) -> Option<i64> {
    Some(match (system, code) {
        ("us_mpa", "G") | ("us_tv", "TV-Y" | "TV-G") => 0,
        ("us_mpa", "PG") | ("us_tv", "TV-Y7" | "TV-Y7-FV" | "TV-PG") => 1,
        ("us_mpa", "PG-13") | ("us_tv", "TV-14") => 2,
        ("us_mpa", "R") | ("us_tv", "TV-MA") => 3,
        ("us_mpa", "NC-17") => 4,
        _ => return None,
    })
}
