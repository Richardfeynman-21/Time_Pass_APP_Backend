-- Add optional description column to campus opportunities.
ALTER TABLE campus_opportunities
    ADD COLUMN IF NOT EXISTS description TEXT;
