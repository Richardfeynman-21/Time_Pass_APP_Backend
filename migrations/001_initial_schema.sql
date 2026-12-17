-- Trashly PostgreSQL 18 Unified Initial Schema
-- Extensions
CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Administrators & Rotating Refresh Tokens
CREATE TABLE admins (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'admin' CHECK (role IN ('super_admin', 'admin')),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    last_login_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_admins_email_lower ON admins (LOWER(email));

CREATE TABLE admin_refresh_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    admin_id UUID NOT NULL REFERENCES admins(id) ON DELETE CASCADE,
    token_hash TEXT UNIQUE NOT NULL,
    family_id UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_admin_refresh_tokens_admin ON admin_refresh_tokens (admin_id);
CREATE INDEX idx_admin_refresh_tokens_expires ON admin_refresh_tokens (expires_at);

-- 2. Users & Profiles
CREATE TABLE users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    google_sub TEXT UNIQUE,
    email TEXT UNIQUE NOT NULL,
    real_name TEXT NOT NULL DEFAULT '',
    roll_no TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL DEFAULT 'student' CHECK (mode IN ('student')),
    is_nitw_student BOOLEAN NOT NULL DEFAULT FALSE,
    domain_label TEXT NOT NULL DEFAULT '@student.nitw.ac.in',
    cohort_badge TEXT NOT NULL DEFAULT 'Permanently locked',
    gender TEXT DEFAULT NULL,
    handle TEXT,
    campus_tag TEXT NOT NULL DEFAULT 'NITW',
    bio TEXT NOT NULL DEFAULT '',
    avatar_emoji TEXT NOT NULL DEFAULT '☕',
    active_deck_id TEXT DEFAULT NULL,
    lead_prompt_label TEXT DEFAULT NULL,
    lead_prompt_answer TEXT DEFAULT NULL,
    second_prompt_label TEXT DEFAULT NULL,
    second_prompt_answer TEXT DEFAULT NULL,
    vibe_chips TEXT[] DEFAULT NULL,
    show_deck_in_connect BOOLEAN DEFAULT NULL,
    interests TEXT[] DEFAULT NULL,
    visibility_mode TEXT NOT NULL DEFAULT 'campusOnly'
        CHECK (visibility_mode IN ('campusOnly', 'matchesOnly')),
    mutual_reveal_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    anonymous_confession_mode BOOLEAN NOT NULL DEFAULT TRUE,
    notif_matches BOOLEAN NOT NULL DEFAULT TRUE,
    notif_messages BOOLEAN NOT NULL DEFAULT TRUE,
    notif_confessions BOOLEAN NOT NULL DEFAULT TRUE,
    recent_searches TEXT[] NOT NULL DEFAULT '{}',
    is_suspended BOOLEAN NOT NULL DEFAULT FALSE,
    suspended_at TIMESTAMPTZ,
    suspended_until TIMESTAMPTZ,
    suspension_reason TEXT,
    suspended_by_admin_id UUID REFERENCES admins(id) ON DELETE SET NULL,
    last_active_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_users_handle_lower ON users (LOWER(handle)) WHERE handle IS NOT NULL;
CREATE INDEX idx_users_connect_active ON users (show_deck_in_connect, visibility_mode, updated_at DESC);
CREATE INDEX idx_users_pending_gender ON users (created_at DESC, id DESC)
    WHERE gender IS NULL OR BTRIM(gender) = '';
CREATE INDEX idx_users_suspended ON users (suspended_at DESC, id DESC)
    WHERE is_suspended = TRUE;

-- 3. Blocked Emails (Prevents login / OAuth registration)
CREATE TABLE blocked_emails (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email TEXT NOT NULL,
    user_id UUID REFERENCES users(id) ON DELETE SET NULL,
    reason TEXT NOT NULL DEFAULT '',
    blocked_by_admin_id UUID REFERENCES admins(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_blocked_emails_lower ON blocked_emails (LOWER(email));

-- 4. Rotating Refresh Tokens & Idempotency Keys
CREATE TABLE refresh_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash TEXT UNIQUE NOT NULL,
    family_id UUID NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_refresh_tokens_user ON refresh_tokens (user_id);
CREATE INDEX idx_refresh_tokens_expires ON refresh_tokens (expires_at);

CREATE TABLE idempotency_keys (
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    scope TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status_code SMALLINT NOT NULL,
    response_body JSONB NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '24 hours',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, scope, idempotency_key)
);

CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys (expires_at);

-- 5. User Devices (FCM / APNs)
CREATE TABLE user_devices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    platform TEXT NOT NULL CHECK (platform IN ('android', 'ios')),
    push_token TEXT UNIQUE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_user_devices_user ON user_devices (user_id);

-- 6. Outbox Notification Jobs
CREATE TABLE notification_jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    channel TEXT NOT NULL CHECK (channel IN ('fcm_push', 'admin_email', 'admin_webhook')),
    recipient_user_id UUID REFERENCES users(id) ON DELETE CASCADE,
    recipient_email TEXT,
    category TEXT NOT NULL,
    dedupe_key TEXT,
    payload JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'processing', 'sent', 'failed', 'cancelled')),
    attempts SMALLINT NOT NULL DEFAULT 0,
    max_attempts SMALLINT NOT NULL DEFAULT 5,
    run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notification_jobs_pending ON notification_jobs (run_at, id) WHERE status = 'pending';
CREATE INDEX idx_notification_jobs_dedupe ON notification_jobs (dedupe_key, created_at DESC) WHERE dedupe_key IS NOT NULL;

-- 7. Media Assets (Cloudflare R2 / S3)
CREATE TABLE media_assets (
    id TEXT PRIMARY KEY,
    user_id UUID REFERENCES users(id) ON DELETE CASCADE,
    admin_id UUID REFERENCES admins(id) ON DELETE SET NULL,
    purpose TEXT NOT NULL CHECK (purpose IN (
        'post_image', 'chat_image', 'post_video', 'chat_video', 'whisper_audio', 'campus_event_image'
    )),
    r2_key TEXT UNIQUE NOT NULL,
    public_url TEXT NOT NULL,
    content_type TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    duration_seconds INT,
    voice_mask TEXT,
    waveform_bars DOUBLE PRECISION[],
    attached_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (user_id IS NOT NULL OR admin_id IS NOT NULL)
);

CREATE INDEX idx_media_assets_quota ON media_assets (user_id, purpose, created_at DESC);
CREATE INDEX idx_media_assets_orphans ON media_assets (created_at) WHERE attached_at IS NULL;

-- 8. Confessions (Guess Who) & Rotating Aliases
CREATE TABLE confessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    number SERIAL UNIQUE NOT NULL,
    author_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    confession_title TEXT NOT NULL DEFAULT 'Confession',
    body TEXT NOT NULL,
    first_letter_clue TEXT DEFAULT NULL,
    branch_clue TEXT DEFAULT NULL,
    custom_clues TEXT[],
    post_without_clues BOOLEAN NOT NULL DEFAULT FALSE,
    score INT NOT NULL DEFAULT 0,
    guess_count INT NOT NULL DEFAULT 0,
    is_featured BOOLEAN NOT NULL DEFAULT TRUE,
    is_hidden BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_confessions_feed ON confessions (is_featured DESC, created_at DESC, id DESC) WHERE NOT is_hidden;
CREATE INDEX idx_confessions_created_id ON confessions (created_at DESC, id DESC) WHERE NOT is_hidden;

CREATE TABLE confession_aliases (
    confession_id UUID NOT NULL REFERENCES confessions(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    alias_number INT NOT NULL,
    PRIMARY KEY (confession_id, user_id),
    UNIQUE (confession_id, alias_number)
);

CREATE TABLE confession_guesses (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    confession_id UUID NOT NULL REFERENCES confessions(id) ON DELETE CASCADE,
    author_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    alias_number INT NOT NULL,
    guess_text TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_confession_guesses_cursor ON confession_guesses (confession_id, created_at DESC, id DESC);

-- 9. Feed Posts, Polls, Votes, Bookmarks, Reports & Threads
CREATE TABLE posts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    author_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    kind TEXT NOT NULL DEFAULT 'standard'
        CHECK (kind IN ('standard', 'movies', 'whisperAudio')),
    audience TEXT NOT NULL DEFAULT 'campus'
        CHECK (audience IN ('campus', 'friends', 'hostel_18k')),
    is_anon BOOLEAN NOT NULL DEFAULT FALSE,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    tags TEXT[] NOT NULL DEFAULT '{}',
    image_urls TEXT[] NOT NULL DEFAULT '{}',
    audio_media_id TEXT REFERENCES media_assets(id) ON DELETE SET NULL,
    audio_url TEXT,
    voice_mask TEXT,
    audio_duration_label TEXT,
    waveform_bars DOUBLE PRECISION[] NOT NULL DEFAULT '{}',
    poll_id UUID,
    poll_question TEXT,
    score INT NOT NULL DEFAULT 0,
    comment_count INT NOT NULL DEFAULT 0,
    is_hidden BOOLEAN NOT NULL DEFAULT FALSE,
    search_vector TSVECTOR,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION posts_search_vector_update() RETURNS TRIGGER AS $$
BEGIN
    NEW.search_vector :=
        setweight(to_tsvector('english', COALESCE(NEW.title, '')), 'A') ||
        setweight(to_tsvector('english', COALESCE(NEW.body, '')), 'B') ||
        setweight(to_tsvector('english', COALESCE(array_to_string(NEW.tags, ' '), '')), 'A');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_posts_search_vector
BEFORE INSERT OR UPDATE OF title, body, tags ON posts
FOR EACH ROW EXECUTE FUNCTION posts_search_vector_update();

CREATE INDEX idx_posts_created_id ON posts (created_at DESC, id DESC) WHERE NOT is_hidden;
CREATE INDEX idx_posts_search_gin ON posts USING GIN (search_vector);
CREATE INDEX idx_posts_tags_gin ON posts USING GIN (tags);

CREATE TABLE poll_options (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    post_id UUID NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    option_text TEXT NOT NULL,
    position SMALLINT NOT NULL,
    votes_count INT NOT NULL DEFAULT 0
);

CREATE INDEX idx_poll_options_post ON poll_options (post_id, position ASC);

CREATE TABLE poll_votes (
    post_id UUID NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    option_id UUID NOT NULL REFERENCES poll_options(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (post_id, user_id)
);

CREATE TABLE post_votes (
    post_id UUID NOT NULL,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    direction SMALLINT NOT NULL CHECK (direction IN (-1, 1)),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (post_id, user_id)
);

CREATE TABLE post_user_states (
    post_id UUID NOT NULL,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    is_bookmarked BOOLEAN NOT NULL DEFAULT FALSE,
    is_muted BOOLEAN NOT NULL DEFAULT FALSE,
    is_hidden BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (post_id, user_id)
);

CREATE INDEX idx_post_user_states_user_hidden ON post_user_states (user_id, post_id) WHERE is_hidden;

CREATE TABLE comments (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    post_id UUID NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    author_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    parent_comment_id UUID REFERENCES comments(id) ON DELETE CASCADE,
    body TEXT NOT NULL,
    score INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_comments_post_created ON comments (post_id, created_at ASC, id ASC);

CREATE TABLE comment_votes (
    comment_id UUID NOT NULL REFERENCES comments(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (comment_id, user_id)
);

-- 10. Official Campus Hub
CREATE TABLE campus_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organizer TEXT NOT NULL,
    is_verified_organizer BOOLEAN NOT NULL DEFAULT TRUE,
    category_tag TEXT NOT NULL,
    status_label TEXT,
    date_label TEXT NOT NULL,
    title TEXT NOT NULL,
    venue_time_line TEXT NOT NULL,
    subtitle TEXT,
    attendee_count INT NOT NULL DEFAULT 0,
    attendee_verb TEXT NOT NULL DEFAULT 'going',
    cover_image_url TEXT,
    headshot_url TEXT,
    starts_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_campus_events_starts ON campus_events (starts_at ASC, id ASC);

CREATE TABLE event_reminders (
    event_id UUID NOT NULL REFERENCES campus_events(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    notification_job_id UUID REFERENCES notification_jobs(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_id, user_id)
);

CREATE TABLE campus_opportunities (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    organization TEXT NOT NULL,
    role_title TEXT NOT NULL,
    type_badge TEXT NOT NULL,
    deadline TEXT NOT NULL,
    stipend_or_perk TEXT NOT NULL,
    eligibility TEXT NOT NULL,
    is_verified BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_campus_opportunities_created ON campus_opportunities (created_at DESC, id DESC);

CREATE TABLE saved_opportunities (
    opportunity_id UUID NOT NULL REFERENCES campus_opportunities(id) ON DELETE CASCADE,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (opportunity_id, user_id)
);

-- 11. Campus Connect (Swipes)
CREATE TABLE connect_swipes (
    swiper_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    target_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    action TEXT NOT NULL CHECK (action IN ('pass', 'like', 'hide', 'decline')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (swiper_id, target_id)
);

CREATE INDEX idx_connect_swipes_target_like ON connect_swipes (target_id, created_at DESC) WHERE action = 'like';

-- 12. Direct Conversations, Messages & Moderation Reports
CREATE TABLE conversations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_low_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    user_high_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    user_low_revealed BOOLEAN NOT NULL DEFAULT FALSE,
    user_high_revealed BOOLEAN NOT NULL DEFAULT FALSE,
    user_low_muted BOOLEAN NOT NULL DEFAULT FALSE,
    user_high_muted BOOLEAN NOT NULL DEFAULT FALSE,
    user_low_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    user_high_deleted BOOLEAN NOT NULL DEFAULT FALSE,
    user_low_last_read_at TIMESTAMPTZ,
    user_high_last_read_at TIMESTAMPTZ,
    is_expiring BOOLEAN NOT NULL DEFAULT FALSE,
    expires_at TIMESTAMPTZ,
    last_message_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_message_preview TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (user_low_id < user_high_id),
    UNIQUE (user_low_id, user_high_id)
);

CREATE INDEX idx_conversations_low ON conversations (user_low_id, last_message_at DESC, id DESC) WHERE NOT user_low_deleted;
CREATE INDEX idx_conversations_high ON conversations (user_high_id, last_message_at DESC, id DESC) WHERE NOT user_high_deleted;

CREATE TABLE messages (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id UUID NOT NULL REFERENCES conversations(id) ON DELETE CASCADE,
    sender_id UUID REFERENCES users(id) ON DELETE SET NULL,
    text TEXT NOT NULL DEFAULT '',
    is_system_notice BOOLEAN NOT NULL DEFAULT FALSE,
    reply_to_message_id UUID REFERENCES messages(id) ON DELETE SET NULL,
    media_id TEXT REFERENCES media_assets(id) ON DELETE SET NULL,
    media_url TEXT,
    audio_media_id TEXT REFERENCES media_assets(id) ON DELETE SET NULL,
    audio_url TEXT,
    audio_duration_label TEXT,
    low_reaction TEXT,
    high_reaction TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_messages_conv_created_id ON messages (conversation_id, created_at DESC, id DESC);

CREATE TABLE moderation_reports (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    target_type TEXT NOT NULL CHECK (target_type IN ('post', 'user', 'chat')),
    target_id UUID NOT NULL,
    reporter_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    message_id UUID REFERENCES messages(id) ON DELETE SET NULL,
    reason TEXT NOT NULL,
    details TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'resolved', 'dismissed')),
    resolved_by_admin_id UUID REFERENCES admins(id) ON DELETE SET NULL,
    resolution_note TEXT,
    resolved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_moderation_reports_post_user_unique
    ON moderation_reports (target_type, target_id, reporter_id)
    WHERE target_type IN ('post', 'user');
CREATE INDEX idx_moderation_reports_target ON moderation_reports (target_type, target_id);
CREATE INDEX idx_moderation_reports_status_created
    ON moderation_reports (status, created_at DESC, id DESC);

-- 13. Support Feedback Tickets & Admin Audit Logs
CREATE TABLE support_tickets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    ticket_code TEXT UNIQUE NOT NULL,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'in_progress', 'resolved')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE admin_audit_logs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    admin_id UUID REFERENCES admins(id) ON DELETE SET NULL,
    action TEXT NOT NULL,
    target_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_admin_audit_logs_created ON admin_audit_logs (created_at DESC, id DESC);

-- 14. Seed Official Campus Hub Starter Data
INSERT INTO campus_events (
    id, organizer, is_verified_organizer, category_tag, status_label,
    date_label, title, venue_time_line, subtitle, attendee_count, attendee_verb, starts_at
) VALUES
    (
        '11111111-1111-4111-8111-111111111101',
        'SpringSpree Core',
        TRUE,
        'Cultural Fest',
        'Registrations Open',
        'FRI · 18 OCT',
        'SpringSpree Midnight Acoustic & Indie Jam',
        'Ambedkar Auditorium · 8:30 PM',
        'Open mic, campus bands, and acoustic sets under the open amphitheatre lights.',
        312,
        'going',
        NOW() + INTERVAL '5 days'
    ),
    (
        '11111111-1111-4111-8111-111111111102',
        'Innovation Garage NITW',
        TRUE,
        'Hackathon',
        '48h Build',
        'SAT · 26 OCT',
        'Campus AI & Systems Buildathon',
        'ALC Innovation Hall · 9:00 AM',
        'Team up across branches to ship campus tools with campus mentors.',
        184,
        'interested',
        NOW() + INTERVAL '12 days'
    )
ON CONFLICT (id) DO NOTHING;

INSERT INTO campus_opportunities (
    id, organization, role_title, type_badge, deadline, stipend_or_perk, eligibility, is_verified
) VALUES
    (
        '22222222-2222-4222-8222-222222222201',
        'NITW Innovation Cell',
        'Summer Product & Systems Intern',
        'Internship',
        'Apply by Nov 15',
        '₹45,000 / mo + PPO',
        'B.Tech / M.Tech ''26 & ''27',
        TRUE
    ),
    (
        '22222222-2222-4222-8222-222222222202',
        'Centre for AI Research',
        'Undergraduate Research Fellow (Distributed ML)',
        'Fellowship',
        'Rolling Review',
        '₹20,000 / mo Grant',
        'All Branches · CGPA 7.5+',
        TRUE
    ),
    (
        '22222222-2222-4222-8222-222222222203',
        'Design & Film Club',
        'Campus Documentary Cinematography Grant',
        'Grant',
        'Apply by Oct 30',
        '₹30,000 Production Kit',
        'Open to all students',
        TRUE
    )
ON CONFLICT (id) DO NOTHING;
