-- Allow campus opportunities (e.g. club recruitments) to omit stipend_or_perk.
ALTER TABLE campus_opportunities
    ALTER COLUMN stipend_or_perk DROP NOT NULL;
