CREATE INDEX jobs_dead_letter_cursor ON jobs (id) WHERE state = 'dead_lettered';
