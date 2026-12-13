-- Allow NULL for users.gender and default gender_label to 'Not found'
-- when a student's roll number is not found in public.boys / public.girls.
ALTER TABLE users
    ALTER COLUMN gender DROP NOT NULL,
    ALTER COLUMN gender SET DEFAULT NULL,
    ALTER COLUMN gender_label SET DEFAULT 'Not found';

UPDATE users
SET gender = NULL,
    gender_label = 'Not found',
    updated_at = NOW()
WHERE gender IS NULL
   OR gender = ''
   OR gender_label IN ('Not set', 'Not shared by Google', 'Unavailable');
