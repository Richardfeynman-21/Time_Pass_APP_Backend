-- Allow polls to opt into multi-option selection.
ALTER TABLE posts
    ADD COLUMN poll_allow_multiple BOOLEAN NOT NULL DEFAULT FALSE;

-- Change poll_votes primary key from (post_id, user_id) to (post_id, user_id, option_id)
-- so a single user can vote for multiple options on multi-select polls.
ALTER TABLE poll_votes
    DROP CONSTRAINT poll_votes_pkey;

ALTER TABLE poll_votes
    ADD PRIMARY KEY (post_id, user_id, option_id);

-- Speeds up recounting votes_count per option in vote_poll.
CREATE INDEX idx_poll_votes_option_id
    ON poll_votes (option_id);
