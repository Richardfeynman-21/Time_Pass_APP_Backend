# Trashly Rust Backend — Complete API Endpoint Reference

**Server Stack:** Rust (`axum 0.8` + `tokio` + `sqlx`) · PostgreSQL 18 · Cloudflare R2 / S3 · FCM HTTP v1 · Resend  
**REST Base Path:** `/api/v1`  
**Health Check:** `GET /healthz`  
**WebSocket:** `WS /ws/realtime?token=<access_token>`

---

## Global Conventions & Security Rules

- **Authentication:** `Authorization: Bearer <access_token>` (15-minute JWT) on all protected routes.
- **Error Envelope:** All errors return JSON in the unified format:
  ```json
  {
    "error": {
      "code": "DOXX_BLOCKED | HANDLE_TAKEN | VALIDATION_ERROR | UNAUTHORIZED | FORBIDDEN | NOT_FOUND | RATE_LIMITED | INTERNAL_ERROR",
      "message": "Human-readable message",
      "field": "optional_field_name"
    }
  }
  ```
- **Cursor Pagination:** Opaque base64-encoded keyset cursors (`?cursor=...&limit=...`) returning `{ "items": [...], "next_cursor": "..." | null }`.
- **Handle Validation:** `^[a-zA-Z0-9_]{3,20}$`, case-insensitive unique (`LOWER(handle)`), checked against an in-memory reserved list (`RESERVED_HANDLES`).
- **Anti-Doxx Guard (`DOXX_BLOCKED`, HTTP 422):** Blocks emails, Indian/8+ digit phone numbers, and NITW roll/registration numbers on confessions, clues, guesses, anonymous posts, and comments.
- **Zero-Leak Match & Reveal Gate:** `/connect/deck` never exposes who liked the caller; `revealed_identity` (`real_name`, `roll_no`) is `null` until both chat participants have mutually revealed (`reveal_status == "mutuallyRevealed"`).
- **Auth Mode:** Strictly Google OAuth 2.0 (PKCE) — no password endpoints; no voice/video WebRTC calling endpoints.

---

## 1. System & Real-Time

| Method & Path | Auth | Query / Request | Response / Behavior |
| :--- | :--- | :--- | :--- |
| `GET /healthz` | Public | — | `200 OK`: `{ "status": "ok", "db": "ok", "online_users": 0 }` (or `503` if DB unreachable) |
| `GET /ws/realtime` | Query `token` | `?token=<access_token>` | Upgrades to WebSocket with 30s Ping/Pong heartbeat & live presence tracking |

### WebSocket Events (`WS /ws/realtime`)
- **Client → Server:**
  - `{"type": "ping"}`
  - `{"type": "typing.start", "chat_id": "<uuid>"}`
  - `{"type": "typing.stop", "chat_id": "<uuid>"}`
- **Server → Client** (`{"type": "...", "payload": {...}}`):
  - `pong` (`{}`)
  - `chat.message.created` (`{ chat_id, message }`)
  - `chat.typing` (`{ chat_id, is_typing }`)
  - `chat.read` (`{ chat_id, read_at }`)
  - `chat.reaction.updated` (`{ chat_id, message_id, reactions }`)
  - `chat.reveal.updated` (`{ chat_id, reveal_status, revealed_identity, system_message }`)
  - `connect.match.created` (`{ conversation }`)
  - `feed.post.metrics` (`{ post_id, score, comment_count }`)

---

## 2. Auth, Google OAuth 2.0 & Handles

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/auth/google/start` | Public | `{ "mode": "student" }` | `{ "session_id", "auth_url", "redirect_uri", "requested_scopes", "expires_in_seconds" }` |
| `GET /api/v1/auth/google/callback` | Public | `?code=...&state=...&error=...` | Exchanges PKCE code, verifies ID token, `@student.nitw.ac.in`, name & email (`openid`, `userinfo.email`, `userinfo.profile`), mints tokens, renders deep-link HTML (`trashly://auth/callback`) |
| `GET /api/v1/auth/session/{session_id}` | Public | Path: `session_id` | `{ "status": "pending" \| "completed" \| "failed" \| "cancelled", "access_token"?, "refresh_token"?, "user"?, "verified_profile"?, "error_message"? }` |
| `GET /api/v1/auth/me` | Bearer | — | `{ "user": UserProfileResponse, "verified_profile": VerifiedCampusProfilePayload, "unread_connect_count": 0 }` |
| `POST /api/v1/auth/refresh` | Public | `{ "refresh_token": "..." }` | Rotates SHA-256 refresh token (revokes family on reuse): `{ "access_token", "refresh_token" }` |
| `POST /api/v1/auth/logout` | Bearer | Optional `{ "refresh_token"?, "push_token"? }` | Revokes refresh token(s) & removes device push token; `204 No Content` |
| `GET /api/v1/users/handles/check` | Public | `?handle=...` | `{ "handle": "...", "availability": "available" \| "tooShort" \| "invalid" \| "taken" }` |
| `GET /api/v1/users/handles/suggestions` | Public | `?count=4` (`1..10`) | `{ "handles": ["silent_spark", ...] }` |
| `POST /api/v1/users/onboarding` | Bearer | `{ "handle": "..." }` | Persists handle (returns `409 HANDLE_TAKEN` if taken); `{ "user": UserProfileResponse }` |

---

## 3. Media Upload & Whisper Audio

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `POST /api/v1/media/presign` | Bearer | `{ "purpose": "post_image" \| "chat_image" \| "post_video" \| "chat_video", "content_type": "image/jpeg" \| "image/webp" \| "image/png" \| "video/mp4", "size_bytes": 412000 }` | Enforces caps (images <= 2 MB, videos <= 10 MB) & 24h quotas (20 images, 3 videos); `{ "media_id", "upload_url", "public_url" }` |
| `POST /api/v1/media/whisper-audio` | Bearer | `multipart/form-data`: `file` (<= 1.5 MB, audio magic-byte checked), `mask` (`deepShadow` \| `highHelium` \| `neutralShift` \| `robotic`), `duration_seconds` (`1..45`) | Applies `ffmpeg` voice mask (`Semaphore(2)`), computes 26 RMS bars, uploads `.m4a` to R2 (24h quota: 10); `{ "media_id", "audio_url", "duration_seconds", "duration_label", "waveform_bars" }` |
| `GET /api/v1/media/audio/{media_id}` | Bearer | Path: `media_id` | `{ "stream_url": "..." }` (CDN URL or short-lived signed R2 GET URL) |

---

## 4. Campus Feed & Search

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/feed` | Bearer | `?filter=hot\|fresh\|top\|confessions\|movies\|whisper&cursor=...&limit=20` | `{ "trending_headline": "...", "items": [FeedPostDto], "next_cursor": "..." \| null }` (`avatar_emoji` included when non-anonymous) |
| `POST /api/v1/posts` | Bearer | `{ "title", "body", "kind": "standard"\|"guessWho"\|"whisperAudio"\|"autoPurge", "audience": "campus"\|"friends"\|"hostel_18k", "is_anon", "location_label"?, "tags"?, "image_media_ids"?, "audio_media_id"?, "voice_mask"?, "poll"?: { "options": [...], "duration_hours", "question"?, "allow_multiple"? }, "expires_in_hours"? }` | `201 Created`: `FeedPostDto` (marks attached media, creates structured poll options; `allow_multiple` defaults to `false`) |
| `DELETE /api/v1/posts/{post_id}` | Bearer | Path: `post_id` | Author-only deletion of a post or confession, cleans up attached media & votes, invalidates caches; `204 No Content` |
| `POST /api/v1/posts/{post_id}/vote` | Bearer | `{ "direction": "up" \| "down" \| "none" }` | Updates score & `hot_score`, broadcasts `feed.post.metrics` via WS; `{ "post_id", "score", "user_vote" }` |
| `POST /api/v1/posts/{post_id}/bookmark` | Bearer | Path: `post_id` | `{ "is_bookmarked": true }` |
| `DELETE /api/v1/posts/{post_id}/bookmark` | Bearer | Path: `post_id` | `{ "is_bookmarked": false }` |
| `POST /api/v1/posts/{post_id}/poll/vote` | Bearer | `{ "option_id": "<uuid>" }` or `{ "option_ids": ["<uuid>", ...] }` (`[]` clears vote; max 1 option when `allow_multiple` is `false`) | `{ "poll": PollSummaryDto }` (`allow_multiple`, `user_voted_option_id`, `user_voted_option_ids`) |
| `POST /api/v1/posts/{post_id}/report` | Bearer | `{ "reason": "harassment" \| "doxxing" \| "spam" \| "other", "details"? }` | Rate limited (**5/hr, 15/24h per account** across all report endpoints, `429 RATE_LIMITED`); auto-hides post at 3+ distinct reporters; sends admin alert; `{ "reported": true }` |
| `GET /api/v1/feed/search` | Bearer | `?q=...&cursor=...&limit=20` | GIN `tsvector` + ILIKE search (`#<number>` & `confession_title` included); `{ "items": [FeedPostDto], "next_cursor" }` |
| `GET /api/v1/search/discovery` | Bearer | — | `{ "trending_headline", "trending_topics", "visual_whispers", "channels", "all_tags" }` |
| `GET /api/v1/users/me/recent-searches` | Bearer | — | `{ "terms": [...] }` |
| `POST /api/v1/users/me/recent-searches` | Bearer | `{ "term": "..." }` | `{ "terms": [...] }` |
| `DELETE /api/v1/users/me/recent-searches` | Bearer | Optional `?term=...` | Clears one term or all recent searches; `204 No Content` |

---

## 5. Thread Detail & Comments

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/threads/{thread_id}` | Bearer | `?sort=best\|top_rated\|newest` | `ThreadDetailDto` (`avatar_emoji` when non-anonymous) with nested `comments[]` tree, vote/bookmark/mute/hide/report flags, poll & audio metadata |
| `POST /api/v1/posts/{thread_id}/comments` | Bearer | `{ "body": "...", "parent_comment_id"?: "<uuid>" }` | Anti-doxx checked; broadcasts `feed.post.metrics` & enqueues FCM push (unless muted); `201 Created`: `{ "comment": ThreadCommentDto, "total_responses" }` |
| `POST /api/v1/comments/{comment_id}/vote` | Bearer | `{ "direction": "up" \| "none" }` | `{ "comment_id", "score", "is_upvoted" }` |
| `POST /api/v1/posts/{thread_id}/mute` | Bearer | Path: `thread_id` | `{ "is_muted": true }` |
| `DELETE /api/v1/posts/{thread_id}/mute` | Bearer | Path: `thread_id` | `{ "is_muted": false }` |
| `POST /api/v1/posts/{thread_id}/hide` | Bearer | Path: `thread_id` | `{ "is_hidden": true }` |
| `DELETE /api/v1/posts/{thread_id}/hide` | Bearer | Path: `thread_id` | `{ "is_hidden": false }` |

---

## 6. Confessions

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/confessions` | Bearer | `?cursor=...&limit=20` | `{ "items": [ConfessionItemDto], "next_cursor" }` (always anonymous; no `author_handle`/`avatar_emoji`; `number`, `confession_title`, top 5 guesses) |
| `POST /api/v1/confessions` | Bearer | `{ "confession_title"?, "body", "first_letter_clue"?, "branch_clue"?, "custom_clues"?, "post_without_clues"? }` | `confession_title` supports `"Guess Who"`, `"NGL"`, or custom text (defaults to `"Confession"`); always anonymous; anti-doxx checked; rate limited to **3 per rolling 24h per account** (`429 RATE_LIMITED`; deletes do not free slots); `201 Created`: `{ "confession": ConfessionItemDto, "feed_post": FeedPostDto }` (tags include `#<number>`) |
| `GET /api/v1/confessions/{confession_id}` | Bearer | Path: `confession_id` | `ConfessionItemDto` (always anonymous; no `author_handle`/`avatar_emoji`; `number`, `confession_title`, up to 30 guesses) |
| `GET /api/v1/confessions/{confession_id}/guesses` | Bearer | `?cursor=...&limit=30` | `{ "confession_id", "guess_count", "items": [ConfessionGuessDto], "next_cursor" }` |
| `POST /api/v1/confessions/{confession_id}/guesses` | Bearer | `{ "guess_text": "..." }` | Anti-doxx checked; assigns rotating per-confession `#AliasXX`, enqueues FCM push; `201 Created`: `{ "guess": ConfessionGuessDto, "guess_count" }` |
| `POST /api/v1/confessions/{confession_id}/report` | Bearer | `{ "reason": "harassment" \| "doxxing" \| "spam" \| "other", "details"? }` | Rate limited (**5/hr, 15/24h per account** across all report endpoints, `429 RATE_LIMITED`); shares `moderation_reports` (`target_type = 'post'`); auto-hides at 3+ distinct reporters & sends admin alert; `{ "reported": true }` |

---

## 7. Official Campus Hub

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/campus/events` | Bearer | `?cursor=...&limit=20` | `{ "items": [CampusEventDto], "reminded_event_ids": [...], "priority_event_ids": [...], "next_cursor" }` |
| `POST /api/v1/campus/events/{event_id}/reminder` | Bearer | Path: `event_id` | Increments `attendee_count` & schedules `fcm_push` job for `starts_at - 30m`; `{ "is_reminded": true, "attendee_count" }` |
| `DELETE /api/v1/campus/events/{event_id}/reminder` | Bearer | Path: `event_id` | Decrements count & cancels pending `notification_jobs` row; `{ "is_reminded": false, "attendee_count" }` |
| `GET /api/v1/campus/opportunities` | Bearer | `?cursor=...&limit=20` | `{ "items": [CampusOpportunityDto], "saved_opportunity_ids": [...], "next_cursor" }` (`stipend_or_perk`, `description`, and `image_url` are nullable) |
| `POST /api/v1/campus/opportunities/{opportunity_id}/save` | Bearer | Path: `opportunity_id` | `{ "is_saved": true }` |
| `DELETE /api/v1/campus/opportunities/{opportunity_id}/save` | Bearer | Path: `opportunity_id` | `{ "is_saved": false }` |
| `POST /api/v1/campus/alumni/wishlist` | Bearer | — | Idempotent (one entry per account via `alumni_wishlist` PK); returns `200 OK`: `{ "is_on_wishlist": true }` |
| `GET /api/v1/campus/map/manifest` | Bearer | — | Latest campus map bundle metadata (`bundle_id`, `version`, `download_url`, `requires_auth`, `size_bytes`, `sha256`, `bounds`, `center`, `file_checksums`) |
| `GET /api/v1/campus/map/bundle` | Bearer | `?version=<version>` (optional; defaults to latest) | Streams `.zip` (`Content-Type: application/zip`, `Content-Length`, `Accept-Ranges: bytes`, `ETag`), supporting `Range` resume (`206 Partial Content` / `416 Range Not Satisfiable`), or `302 Found` to external R2/CDN URL |

---

## 8. Campus Connect

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/connect/deck` | Bearer | `?filter=verifiedStudents\|nightOwls\|movieAndMusic\|stemAndOutdoors&limit=20` | `{ "profiles": [ConnectProfileDto] }` (zero-leak: never exposes inbound likes; `403 DECK_REQUIRED` if deck unconfigured) |
| `GET /api/v1/connect/pulse` | Bearer | — | `{ "matches_tonight": 0, "active_users_now": 0 }` |
| `GET /api/v1/connect/sparks` | Bearer | — | `{ "sparks": [SparkDto] }` (recent matches) |
| `GET /api/v1/connect/requests` | Bearer | — | `{ "requests": [ConnectRequestDto] }` (inbound likes; `403 DECK_REQUIRED` if deck unconfigured) |
| `POST /api/v1/connect/requests/{request_id}/accept` | Bearer | Path: `request_id` | Accepts inbound like, creates `conversations` row, pushes `connect.match.created` over WS & FCM; `{ "is_mutual_match": true, "conversation": ChatConversationDto }` |
| `POST /api/v1/connect/requests/{request_id}/decline` | Bearer | Path: `request_id` | Declines inbound like (`decline` swipe); `{ "ok": true }` |
| `POST /api/v1/connect/deck/reset` | Bearer | — | Clears `pass` swipes & returns refreshed `{ "profiles": [ConnectProfileDto] }` (`403 DECK_REQUIRED` if deck unconfigured) |
| `GET /api/v1/connect/deck-presets` | Bearer | — | `{ "presets": [...], "prompt_options": [...], "vibe_pool": [...], "interest_pool": [...] }` |
| `POST /api/v1/connect/profiles/{profile_id}/pass` | Bearer | Path: `profile_id` | `{ "ok": true }` |
| `POST /api/v1/connect/profiles/{profile_id}/like` | Bearer | Path: `profile_id` | Atomic match check; on mutual match creates `conversations` row, pushes `connect.match.created` over WS, enqueues FCM push; `{ "is_mutual_match": bool, "conversation": ChatConversationDto \| null }` |
| `POST /api/v1/connect/profiles/{profile_id}/hide` | Bearer | Path: `profile_id` | `{ "hidden": true }` |
| `POST /api/v1/connect/profiles/{profile_id}/report` | Bearer | `{ "reason": "..." }` | Rate limited (**5/hr, 15/24h per account** across all report endpoints, `429 RATE_LIMITED`); enqueues admin alert; `{ "reported": true }` |

---

## 9. Direct Messages & Mutual Reveal

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/chats` | Bearer | `?filter=all\|mutualReveals\|expiring&cursor=...&limit=20` | `{ "items": [ChatConversationDto], "next_cursor" }` (includes `gender_symbol`, `gender_label`; `revealed_identity` gated by `mutuallyRevealed`) |
| `GET /api/v1/chats/{chat_id}` | Bearer | Optional `?mark_read=true` | `ChatConversationDto` (`gender_symbol`, `gender_label`; optionally marks unread messages as read & emits `chat.read` once) |
| `DELETE /api/v1/chats/{chat_id}` | Bearer | Path: `chat_id` | Soft-deletes caller's side (deletes row if both deleted); `204 No Content` |
| `GET /api/v1/chats/{chat_id}/messages` | Bearer | `?cursor=...&limit=20` (`max 100`), optional `&mark_read=true` | `{ "items": [ChatMessageDto], "next_cursor" }` (returned newest→oldest per page) |
| `POST /api/v1/chats/{chat_id}/messages` | Bearer | `{ "text"?, "reply_to_message_id"?, "media_id"?, "audio_media_id"?, "client_nonce"? }` (`Idempotency-Key` header supported) | Idempotent on `Idempotency-Key`/`client_nonce`; pushes `chat.message.created` over WS; enqueues FCM push if peer offline & unmuted; `201 Created`: `ChatMessageDto` |
| `POST /api/v1/chats/{chat_id}/read` | Bearer | Optional `{ "last_read_message_id"? }` | Idempotent (no-op if already read); pushes `chat.read` over WS when unread > 0; `{ "unread_count": 0 }` |
| `PUT /api/v1/chats/{chat_id}/messages/{message_id}/reaction` | Bearer | `{ "emoji": "❤️" \| "😂" \| "😮" \| "😢" \| "👍" \| "🔥" }` | Pushes `chat.reaction.updated` over WS; `{ "message_id", "reactions" }` |
| `DELETE /api/v1/chats/{chat_id}/messages/{message_id}/reaction` | Bearer | Path: `chat_id`, `message_id` | Pushes `chat.reaction.updated` over WS; `204 No Content` |
| `POST /api/v1/chats/{chat_id}/messages/{message_id}/forward` | Bearer | `{ "target_chat_id": "<uuid>", "client_nonce"? }` (`Idempotency-Key` header supported) | Idempotent on `Idempotency-Key`/`client_nonce`; copies message to target chat & pushes WS/FCM; `201 Created`: `ChatMessageDto` |
| `POST /api/v1/chats/{chat_id}/reveal` | Bearer | `{ "accept": true }` | Idempotent (no-op if caller already consented); updates reveal consent, inserts system notice, pushes `chat.reveal.updated` & FCM; `{ "reveal_status", "revealed_identity", "system_message" }` |
| `PATCH /api/v1/chats/{chat_id}/mute` | Bearer | `{ "is_muted": bool }` | `{ "is_muted": bool }` |
| `POST /api/v1/chats/{chat_id}/report` | Bearer | `{ "message_id"?: "<uuid>", "reason": "..." }` | Rate limited (**5/hr, 15/24h per account** across all report endpoints, `429 RATE_LIMITED`); enqueues admin alert; `{ "reported": true }` |

---

## 10. Profile, Devices, Support & Admin

| Method & Path | Auth | Request / Query | Response |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/users/me` | Bearer | — | `UserProfileResponse` |
| `GET /api/v1/users/me/activity` | Bearer | `?filter=all\|post\|posts\|confession\|confessions` | `{ "items": [MyActivityItemDto], "posts_count": 0, "confessions_count": 0 }` |
| `PATCH /api/v1/users/me` | Bearer | `{ "bio"?: "<=120 chars", "avatar_emoji"? }` | `UserProfileResponse` |
| `DELETE /api/v1/users/me` | Bearer | `{ "confirm": true }` | Cascades user deletion + cleans up user R2 objects; `204 No Content` |
| `PATCH /api/v1/users/me/handle` | Bearer | `{ "handle": "..." }` | Validates `^[a-zA-Z0-9_]{3,20}$` & reserved list; `{ "handle": "..." }` |
| `PUT /api/v1/users/me/deck` | Bearer | `{ "active_deck_id", "lead_prompt_label", "lead_prompt_answer" (1..110), "second_prompt_label"?, "second_prompt_answer"? (1..110), "vibe_chips" (1..4), "show_deck_in_connect" }` | `UserProfileResponse` |
| `PATCH /api/v1/users/me/about` | Bearer | `{ "gender"?, "interests" (1..6), "relationship_preference": "datingAndFriends"\|"datingOnly"\|"friendsOnly" }` | `UserProfileResponse` (updates user's About Me profile & gender) |
| `PATCH /api/v1/users/me/privacy` | Bearer | `{ "visibility_mode": "campusOnly"\|"matchesOnly", "mutual_reveal_enabled"?, "anonymous_confession_mode" }` | `UserProfileResponse` |
| `PATCH /api/v1/users/me/notifications` | Bearer | `{ "notif_matches", "notif_messages", "notif_confessions" }` | `UserProfileResponse` |
| `POST /api/v1/users/me/devices` | Bearer | `{ "platform": "android" \| "ios", "push_token": "..." }` | Upserts FCM/APNs device token; `204 No Content` |
| `POST /api/v1/support/feedback` | Bearer | `{ "message": "..." }` | Creates `support_tickets` row & enqueues admin alert; `{ "ticket_id": "sup_xxxxxxxx" }` |
| `POST /api/v1/admin/notifications/broadcast` | **Admin Bearer** | `{ "title", "body", "channel_id"?: "matches"\|"messages"\|"confessions", "route"?, "entity_id"? }` | Fan-out enqueues `fcm_push` jobs for all active `user_devices`; `{ "enqueued_users": 0 }` |

> **Admin Portal Endpoints:** See [ADMIN_API_DOCS.md](../Admin_Frontend/ADMIN_API_DOCS.md) for the complete Admin Portal API reference (admin auth, campus events & opportunities CRUD, user suspension & email blocking, pending-gender verification exception, and content moderation).
