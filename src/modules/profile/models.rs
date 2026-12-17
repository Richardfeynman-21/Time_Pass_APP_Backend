use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::{
    error::AppResult,
    state::{AuthPortalMode, VerifiedCampusProfilePayload},
};

#[derive(Debug, Clone, FromRow)]
#[allow(dead_code)]
pub struct UserRow {
    pub id: Uuid,
    pub email: String,
    pub real_name: String,
    pub roll_no: String,
    pub mode: String,
    pub is_nitw_student: bool,
    pub domain_label: String,
    pub cohort_badge: String,
    pub gender: Option<String>,
    pub handle: Option<String>,
    pub campus_tag: String,
    pub bio: String,
    pub avatar_emoji: String,
    pub active_deck_id: Option<String>,
    pub lead_prompt_label: Option<String>,
    pub lead_prompt_answer: Option<String>,
    pub second_prompt_label: Option<String>,
    pub second_prompt_answer: Option<String>,
    pub vibe_chips: Option<Vec<String>>,
    pub show_deck_in_connect: Option<bool>,
    pub interests: Option<Vec<String>>,
    pub visibility_mode: String,
    pub mutual_reveal_enabled: bool,
    pub anonymous_confession_mode: bool,
    pub notif_matches: bool,
    pub notif_messages: bool,
    pub notif_confessions: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeckDto {
    pub active_deck_id: Option<String>,
    pub lead_prompt_label: Option<String>,
    pub lead_prompt_answer: Option<String>,
    pub second_prompt_label: Option<String>,
    pub second_prompt_answer: Option<String>,
    pub vibe_chips: Option<Vec<String>>,
    pub show_deck_in_connect: Option<bool>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AboutMeDto {
    pub gender: Option<String>,
    pub interests: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PrivacyDto {
    pub visibility_mode: String,
    pub mutual_reveal_enabled: bool,
    pub anonymous_confession_mode: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct NotificationsDto {
    pub notif_matches: bool,
    pub notif_messages: bool,
    pub notif_confessions: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct UserProfileResponse {
    pub id: Uuid,
    pub onboarded: bool,
    pub handle: Option<String>,
    pub locked_email: String,
    pub campus_tag: String,
    pub bio: String,
    pub avatar_emoji: String,
    pub matches_count: i64,
    pub posts_count: i64,
    pub confessions_count: i64,
    pub deck: DeckDto,
    pub about_me: AboutMeDto,
    pub privacy: PrivacyDto,
    pub notifications: NotificationsDto,
}

impl UserRow {
    pub fn display_gender(&self) -> String {
        self.gender
            .as_deref()
            .map(str::trim)
            .filter(|g| !g.is_empty())
            .unwrap_or("Not found")
            .to_string()
    }

    pub fn to_verified_profile(&self) -> VerifiedCampusProfilePayload {
        VerifiedCampusProfilePayload {
            gender_label: self.display_gender(),
            domain_label: self.domain_label.clone(),
            cohort_badge: self.cohort_badge.clone(),
            mode: AuthPortalMode::Student,
            email: Some(self.email.clone()),
            is_nitw_student: self.is_nitw_student,
        }
    }

    pub fn to_profile_response(
        &self,
        matches_count: i64,
        posts_count: i64,
        confessions_count: i64,
    ) -> UserProfileResponse {
        let onboarded = self.handle.as_deref().is_some_and(|h| !h.is_empty());
        UserProfileResponse {
            id: self.id,
            onboarded,
            handle: self.handle.clone(),
            locked_email: self.email.clone(),
            campus_tag: self.campus_tag.clone(),
            bio: self.bio.clone(),
            avatar_emoji: self.avatar_emoji.clone(),
            matches_count,
            posts_count,
            confessions_count,
            deck: DeckDto {
                active_deck_id: self.active_deck_id.clone(),
                lead_prompt_label: self.lead_prompt_label.clone(),
                lead_prompt_answer: self.lead_prompt_answer.clone(),
                second_prompt_label: self.second_prompt_label.clone(),
                second_prompt_answer: self.second_prompt_answer.clone(),
                vibe_chips: self.vibe_chips.clone(),
                show_deck_in_connect: self.show_deck_in_connect,
            },
            about_me: AboutMeDto {
                gender: self.gender.clone(),
                interests: self.interests.clone().unwrap_or_default(),
            },
            privacy: PrivacyDto {
                visibility_mode: self.visibility_mode.clone(),
                mutual_reveal_enabled: self.mutual_reveal_enabled,
                anonymous_confession_mode: self.anonymous_confession_mode,
            },
            notifications: NotificationsDto {
                notif_matches: self.notif_matches,
                notif_messages: self.notif_messages,
                notif_confessions: self.notif_confessions,
            },
        }
    }
}

pub async fn fetch_user_profile(db: &PgPool, user_id: Uuid) -> AppResult<UserProfileResponse> {
    let user: UserRow = sqlx::query_as(
        r#"
        SELECT id, email, real_name, roll_no, mode, is_nitw_student, domain_label, cohort_badge,
               gender, handle,
               campus_tag, bio, avatar_emoji, active_deck_id, lead_prompt_label,
               lead_prompt_answer, second_prompt_label, second_prompt_answer,
               vibe_chips, show_deck_in_connect, interests,
               visibility_mode, mutual_reveal_enabled,
               anonymous_confession_mode, notif_matches, notif_messages,
               notif_confessions, created_at
        FROM users WHERE id = $1
        "#,
    )
    .bind(user_id)
    .fetch_one(db)
    .await?;

    let counts: (i64, i64, i64) = sqlx::query_as(
        r#"
        SELECT
            (SELECT COUNT(*) FROM conversations WHERE (user_low_id = $1 AND NOT user_low_deleted) OR (user_high_id = $1 AND NOT user_high_deleted)),
            (SELECT COUNT(*) FROM posts WHERE author_id = $1 AND NOT is_hidden),
            (SELECT COUNT(*) FROM confessions WHERE author_id = $1 AND NOT is_hidden)
        "#,
    )
    .bind(user_id)
    .fetch_one(db)
    .await?;

    Ok(user.to_profile_response(counts.0, counts.1, counts.2))
}
