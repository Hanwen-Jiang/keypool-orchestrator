CREATE UNIQUE INDEX attempts_one_active_job_idx
    ON attempts (job_id)
    WHERE state IN ('pending', 'running', 'paused');
