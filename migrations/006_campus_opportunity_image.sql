-- Add optional image URL column to campus opportunities.
ALTER TABLE campus_opportunities
    ADD COLUMN IF NOT EXISTS image_url TEXT;
