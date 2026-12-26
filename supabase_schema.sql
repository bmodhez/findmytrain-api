-- Run this once in Supabase Dashboard -> SQL Editor for Find My Train Cell-Tower DB.

CREATE TABLE IF NOT EXISTS public.cell_tower_reports (
    id BIGSERIAL PRIMARY KEY,
    mcc INT NOT NULL,
    mnc INT NOT NULL,
    lac INT NOT NULL,
    cell_id BIGINT NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lon DOUBLE PRECISION NOT NULL,
    train_no VARCHAR(16),
    ts TIMESTAMPTZ DEFAULT NOW(),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.cell_tower_locations (
    id BIGSERIAL PRIMARY KEY,
    mcc INT NOT NULL,
    mnc INT NOT NULL,
    lac INT NOT NULL,
    cell_id BIGINT NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lon DOUBLE PRECISION NOT NULL,
    sample_count INT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (mcc, mnc, lac, cell_id)
);

CREATE INDEX IF NOT EXISTS idx_ct_loc_lookup
    ON public.cell_tower_locations (mcc, mnc, lac, cell_id);

-- Atomic RPC called by FastAPI serverless via Supabase REST (zero TCP pool needed)
CREATE OR REPLACE FUNCTION public.upsert_cell_tower_observation(
    p_mcc INT,
    p_mnc INT,
    p_lac INT,
    p_cell_id BIGINT,
    p_lat DOUBLE PRECISION,
    p_lon DOUBLE PRECISION,
    p_train_no TEXT DEFAULT NULL,
    p_ts TIMESTAMPTZ DEFAULT NOW()
) RETURNS VOID
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
    INSERT INTO public.cell_tower_reports (mcc, mnc, lac, cell_id, lat, lon, train_no, ts)
    VALUES (p_mcc, p_mnc, p_lac, p_cell_id, p_lat, p_lon, p_train_no, COALESCE(p_ts, NOW()));

    INSERT INTO public.cell_tower_locations (mcc, mnc, lac, cell_id, lat, lon, sample_count, updated_at)
    VALUES (p_mcc, p_mnc, p_lac, p_cell_id, p_lat, p_lon, 1, NOW())
    ON CONFLICT (mcc, mnc, lac, cell_id)
    DO UPDATE SET
        lat = (public.cell_tower_locations.lat * public.cell_tower_locations.sample_count + EXCLUDED.lat)
              / (public.cell_tower_locations.sample_count + 1),
        lon = (public.cell_tower_locations.lon * public.cell_tower_locations.sample_count + EXCLUDED.lon)
              / (public.cell_tower_locations.sample_count + 1),
        sample_count = public.cell_tower_locations.sample_count + 1,
        updated_at = NOW();
END;
$$;

-- Community Platform Number Contributions, Correction History & Majority Verification
CREATE TABLE IF NOT EXISTS public.platform_contributions (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(64) NOT NULL DEFAULT '',
    device_id VARCHAR(64) NOT NULL,
    train_no VARCHAR(16) NOT NULL,
    station_code VARCHAR(16) NOT NULL,
    direction VARCHAR(32) NOT NULL DEFAULT 'ALL',
    vote VARCHAR(16) NOT NULL,
    previous_platform VARCHAR(8),
    suggested_platform VARCHAR(8) NOT NULL,
    base_platform VARCHAR(8),
    verification_status VARCHAR(24) NOT NULL DEFAULT 'PENDING_VERIFICATION'
        CHECK (verification_status IN ('PENDING_VERIFICATION', 'APPROVED', 'REJECTED', 'SUPERSEDED')),
    vote_count INT NOT NULL DEFAULT 1,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    notified BOOLEAN NOT NULL DEFAULT FALSE,
    approved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Safe schema evolution for pre-existing deployments
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS user_id VARCHAR(64) NOT NULL DEFAULT '';
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS direction VARCHAR(32) NOT NULL DEFAULT 'ALL';
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS previous_platform VARCHAR(8);
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS verification_status VARCHAR(24) NOT NULL DEFAULT 'PENDING_VERIFICATION';
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS vote_count INT NOT NULL DEFAULT 1;
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS notified BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE public.platform_contributions ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_platform_contrib_group_active
    ON public.platform_contributions (train_no, station_code, direction, is_active);

CREATE UNIQUE INDEX IF NOT EXISTS idx_platform_contrib_one_active_per_user
    ON public.platform_contributions (COALESCE(NULLIF(user_id, ''), device_id), train_no, station_code, direction)
    WHERE is_active = TRUE;

CREATE TABLE IF NOT EXISTS public.platform_consensus (
    id BIGSERIAL PRIMARY KEY,
    train_no VARCHAR(16) NOT NULL,
    station_code VARCHAR(16) NOT NULL,
    direction VARCHAR(32) NOT NULL DEFAULT 'ALL',
    verified_platform VARCHAR(8),
    previous_verified_platform VARCHAR(8),
    candidate_platform VARCHAR(8),
    candidate_votes INT NOT NULL DEFAULT 0,
    total_votes INT NOT NULL DEFAULT 0,
    agreement_pct NUMERIC(5, 2) NOT NULL DEFAULT 0,
    confirmations INT NOT NULL DEFAULT 0,
    epoch INT NOT NULL DEFAULT 0,
    approved_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (train_no, station_code, direction)
);

ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS direction VARCHAR(32) NOT NULL DEFAULT 'ALL';
ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS previous_verified_platform VARCHAR(8);
ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS total_votes INT NOT NULL DEFAULT 0;
ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS agreement_pct NUMERIC(5, 2) NOT NULL DEFAULT 0;
ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS epoch INT NOT NULL DEFAULT 0;
ALTER TABLE public.platform_consensus ADD COLUMN IF NOT EXISTS approved_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_platform_consensus_train
    ON public.platform_consensus (train_no);

CREATE OR REPLACE FUNCTION public.submit_platform_correction(
    p_train_no TEXT,
    p_station_code TEXT,
    p_direction TEXT,
    p_user_id TEXT,
    p_vote TEXT,
    p_suggested_platform TEXT,
    p_previous_platform TEXT DEFAULT NULL
)
RETURNS JSONB
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    v_train TEXT := UPPER(BTRIM(COALESCE(p_train_no, '')));
    v_station TEXT := UPPER(BTRIM(COALESCE(p_station_code, '')));
    v_dir TEXT := COALESCE(NULLIF(UPPER(BTRIM(COALESCE(p_direction, ''))), ''), 'ALL');
    v_user TEXT := BTRIM(COALESCE(p_user_id, ''));
    v_vote TEXT := LOWER(BTRIM(COALESCE(p_vote, '')));
    v_plat TEXT := BTRIM(COALESCE(p_suggested_platform, ''));
    v_prev TEXT := NULLIF(BTRIM(COALESCE(p_previous_platform, '')), '');
    v_plat_num INT;
    v_lock_key TEXT;
    v_existing RECORD;
    v_cons RECORD;
    v_top_plat TEXT := NULL;
    v_top_votes INT := 0;
    v_second_votes INT := 0;
    v_total_votes INT := 0;
    v_confirm_votes INT := 0;
    v_agreement NUMERIC(5, 2) := 0;
    v_approved BOOLEAN := FALSE;
    v_now TIMESTAMPTZ := NOW();
    v_user_count INT := 0;
    v_new_id BIGINT;
BEGIN
    IF v_train = '' OR v_station = '' OR v_user = '' THEN
        RAISE EXCEPTION 'train_no, station_code, and user_id are required';
    END IF;
    IF v_vote NOT IN ('confirm', 'correct') THEN
        RAISE EXCEPTION 'vote must be confirm or correct';
    END IF;
    IF v_plat !~ '^[1-9][0-9]?$' THEN
        RAISE EXCEPTION 'suggested_platform must be a positive integer (1-30)';
    END IF;
    v_plat_num := v_plat::INT;
    IF v_plat_num < 1 OR v_plat_num > 30 THEN
        RAISE EXCEPTION 'suggested_platform must be between 1 and 30';
    END IF;
    v_plat := v_plat_num::TEXT;

    -- Serialize concurrent votes for the exact (train, station, direction) tuple
    v_lock_key := 'pf:' || v_train || ':' || v_station || ':' || v_dir;
    PERFORM pg_advisory_xact_lock(hashtext(v_lock_key));

    SELECT * INTO v_cons
    FROM public.platform_consensus
    WHERE train_no = v_train AND station_code = v_station AND direction = v_dir;

    IF v_prev IS NULL AND v_cons IS NOT NULL THEN
        v_prev := v_cons.verified_platform;
    END IF;

    -- Check active vote by same user
    SELECT * INTO v_existing
    FROM public.platform_contributions
    WHERE train_no = v_train
      AND station_code = v_station
      AND direction = v_dir
      AND COALESCE(NULLIF(user_id, ''), device_id) = v_user
      AND is_active = TRUE
    ORDER BY id DESC
    LIMIT 1;

    IF v_existing IS NOT NULL AND v_existing.suggested_platform = v_plat AND v_existing.vote = v_vote THEN
        SELECT COUNT(*) INTO v_user_count
        FROM public.platform_contributions
        WHERE COALESCE(NULLIF(user_id, ''), device_id) = v_user
          AND verification_status IN ('PENDING_VERIFICATION', 'APPROVED');

        RETURN jsonb_build_object(
            'status', 'ok',
            'duplicate', TRUE,
            'verificationStatus', v_existing.verification_status,
            'verifiedPlatform', CASE WHEN v_cons IS NOT NULL THEN v_cons.verified_platform ELSE NULL END,
            'userPendingPlatform', CASE WHEN v_existing.verification_status = 'PENDING_VERIFICATION' THEN v_existing.suggested_platform ELSE NULL END,
            'candidatePlatform', CASE WHEN v_cons IS NOT NULL THEN v_cons.candidate_platform ELSE v_plat END,
            'candidateVotes', COALESCE(v_cons.candidate_votes, 1),
            'totalVotes', COALESCE(v_cons.total_votes, 1),
            'agreementPct', COALESCE(v_cons.agreement_pct, 100.0),
            'userContributionCount', GREATEST(1, v_user_count),
            'approvedNow', FALSE
        );
    END IF;

    IF v_existing IS NOT NULL THEN
        UPDATE public.platform_contributions
        SET verification_status = 'SUPERSEDED',
            is_active = FALSE,
            updated_at = v_now
        WHERE id = v_existing.id;
    END IF;

    -- If global verified platform is already v_plat and vote is confirm/correct from same epoch, keep duplicate protection
    INSERT INTO public.platform_contributions (
        user_id, device_id, train_no, station_code, direction, vote,
        previous_platform, suggested_platform, base_platform,
        verification_status, vote_count, is_active, notified, created_at, updated_at
    ) VALUES (
        v_user, v_user, v_train, v_station, v_dir, v_vote,
        v_prev, v_plat, v_prev,
        'PENDING_VERIFICATION', 1, TRUE, FALSE, v_now, v_now
    )
    RETURNING id INTO v_new_id;

    -- Aggregate distinct user active votes for (train_no, station_code, direction)
    SELECT COALESCE(COUNT(*), 0) INTO v_total_votes
    FROM public.platform_contributions
    WHERE train_no = v_train AND station_code = v_station AND direction = v_dir AND is_active = TRUE;

    SELECT suggested_platform, COUNT(*)::INT INTO v_top_plat, v_top_votes
    FROM public.platform_contributions
    WHERE train_no = v_train AND station_code = v_station AND direction = v_dir AND is_active = TRUE
    GROUP BY suggested_platform
    ORDER BY COUNT(*) DESC, MAX(id) ASC
    LIMIT 1;

    SELECT COALESCE(COUNT(*), 0)::INT INTO v_second_votes
    FROM public.platform_contributions
    WHERE train_no = v_train AND station_code = v_station AND direction = v_dir AND is_active = TRUE
      AND suggested_platform <> v_top_plat
    GROUP BY suggested_platform
    ORDER BY COUNT(*) DESC
    LIMIT 1;

    SELECT COALESCE(COUNT(*), 0)::INT INTO v_confirm_votes
    FROM public.platform_contributions
    WHERE train_no = v_train AND station_code = v_station AND direction = v_dir AND is_active = TRUE
      AND vote = 'confirm';

    IF v_total_votes > 0 THEN
        v_agreement := ROUND((v_top_votes::NUMERIC * 100.0) / v_total_votes::NUMERIC, 2);
    END IF;

    -- Majority consensus requires >= 5 unique users AND >= 70% agreement AND strict top winner (no tie)
    IF v_top_plat IS NOT NULL AND v_top_votes >= 5 AND (v_top_votes * 100) >= (70 * v_total_votes) AND v_top_votes > COALESCE(v_second_votes, 0) THEN
        v_approved := TRUE;

        UPDATE public.platform_contributions
        SET verification_status = CASE
                WHEN suggested_platform = v_top_plat THEN 'APPROVED'
                ELSE 'REJECTED'
            END,
            approved_at = CASE WHEN suggested_platform = v_top_plat THEN v_now ELSE NULL END,
            vote_count = CASE WHEN suggested_platform = v_top_plat THEN v_top_votes ELSE 1 END,
            is_active = FALSE,
            notified = FALSE,
            updated_at = v_now
        WHERE train_no = v_train AND station_code = v_station AND direction = v_dir AND is_active = TRUE;

        INSERT INTO public.platform_consensus (
            train_no, station_code, direction, verified_platform, previous_verified_platform,
            candidate_platform, candidate_votes, total_votes, agreement_pct,
            confirmations, epoch, approved_at, updated_at
        ) VALUES (
            v_train, v_station, v_dir, v_top_plat, CASE WHEN v_cons IS NOT NULL THEN v_cons.verified_platform ELSE v_prev END,
            v_top_plat, v_top_votes, v_total_votes, v_agreement,
            v_confirm_votes, COALESCE(v_cons.epoch, 0) + 1, v_now, v_now
        )
        ON CONFLICT (train_no, station_code, direction)
        DO UPDATE SET
            previous_verified_platform = COALESCE(public.platform_consensus.verified_platform, EXCLUDED.previous_verified_platform),
            verified_platform = EXCLUDED.verified_platform,
            candidate_platform = EXCLUDED.candidate_platform,
            candidate_votes = EXCLUDED.candidate_votes,
            total_votes = EXCLUDED.total_votes,
            agreement_pct = EXCLUDED.agreement_pct,
            confirmations = EXCLUDED.confirmations,
            epoch = public.platform_consensus.epoch + 1,
            approved_at = EXCLUDED.approved_at,
            updated_at = EXCLUDED.updated_at;
    ELSE
        INSERT INTO public.platform_consensus (
            train_no, station_code, direction, verified_platform, previous_verified_platform,
            candidate_platform, candidate_votes, total_votes, agreement_pct,
            confirmations, updated_at
        ) VALUES (
            v_train, v_station, v_dir, CASE WHEN v_cons IS NOT NULL THEN v_cons.verified_platform ELSE NULL END, v_prev,
            v_top_plat, v_top_votes, v_total_votes, v_agreement,
            v_confirm_votes, v_now
        )
        ON CONFLICT (train_no, station_code, direction)
        DO UPDATE SET
            candidate_platform = EXCLUDED.candidate_platform,
            candidate_votes = EXCLUDED.candidate_votes,
            total_votes = EXCLUDED.total_votes,
            agreement_pct = EXCLUDED.agreement_pct,
            confirmations = EXCLUDED.confirmations,
            updated_at = EXCLUDED.updated_at;
    END IF;

    SELECT COUNT(*) INTO v_user_count
    FROM public.platform_contributions
    WHERE COALESCE(NULLIF(user_id, ''), device_id) = v_user
      AND verification_status IN ('PENDING_VERIFICATION', 'APPROVED');

    RETURN jsonb_build_object(
        'status', 'ok',
        'duplicate', FALSE,
        'verificationStatus', CASE WHEN v_approved AND v_plat = v_top_plat THEN 'APPROVED' WHEN v_approved THEN 'REJECTED' ELSE 'PENDING_VERIFICATION' END,
        'verifiedPlatform', CASE WHEN v_approved THEN v_top_plat WHEN v_cons IS NOT NULL THEN v_cons.verified_platform ELSE NULL END,
        'userPendingPlatform', CASE WHEN v_approved THEN NULL ELSE v_plat END,
        'candidatePlatform', v_top_plat,
        'candidateVotes', v_top_votes,
        'totalVotes', v_total_votes,
        'agreementPct', v_agreement,
        'userContributionCount', GREATEST(1, v_user_count),
        'approvedNow', v_approved
    );
END;
$$;

-- Dynamic Railway News & Service Alerts (curated announcements & live block advisories)
CREATE TABLE IF NOT EXISTS public.railway_alerts (
    id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_label TEXT,
    expires_at TIMESTAMPTZ,
    summary TEXT DEFAULT '',
    sections JSONB NOT NULL DEFAULT '[]'::jsonb,
    source_url TEXT,
    source_name TEXT DEFAULT 'Indian Railways',
    category VARCHAR(24) NOT NULL DEFAULT 'general',
    priority INT NOT NULL DEFAULT 10,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_railway_alerts_active_pub
    ON public.railway_alerts (is_active, priority DESC, published_at DESC);

-- Express Train Search Activity (rolling-window popularity aggregation)
CREATE TABLE IF NOT EXISTS public.train_search_events (
    id BIGSERIAL PRIMARY KEY,
    train_no VARCHAR(16) NOT NULL,
    searched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_train_search_events_window_train
    ON public.train_search_events (searched_at DESC, train_no);

CREATE INDEX IF NOT EXISTS idx_train_search_events_train_no
    ON public.train_search_events (train_no);

CREATE OR REPLACE FUNCTION public.get_popular_trains_ranked(
    p_window_hours INT DEFAULT 168,
    p_limit INT DEFAULT 10
)
RETURNS TABLE (
    train_no VARCHAR(16),
    search_count BIGINT,
    last_searched_at TIMESTAMPTZ
)
LANGUAGE sql
STABLE
AS $$
    SELECT
        e.train_no,
        COUNT(*)::BIGINT AS search_count,
        MAX(e.searched_at) AS last_searched_at
    FROM public.train_search_events e
    WHERE e.searched_at >= NOW() - make_interval(hours => GREATEST(1, p_window_hours))
    GROUP BY e.train_no
    ORDER BY search_count DESC, last_searched_at DESC
    LIMIT GREATEST(1, LEAST(50, p_limit));
$$;

-- User Issue Reports (Report Issue side-menu form)
CREATE TABLE IF NOT EXISTS public.issue_reports (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(64),
    category VARCHAR(64) NOT NULL,
    description TEXT NOT NULL,
    contact VARCHAR(120),
    client_request_id VARCHAR(64) UNIQUE,
    status VARCHAR(24) NOT NULL DEFAULT 'Pending'
        CHECK (status IN ('Pending', 'In Progress', 'Resolved', 'Rejected')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_issue_reports_status_created
    ON public.issue_reports (status, created_at DESC);

-- Feature Suggestions (Suggest a Feature side-menu form)
CREATE TABLE IF NOT EXISTS public.feature_suggestions (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(64),
    title VARCHAR(160) NOT NULL,
    description TEXT NOT NULL,
    client_request_id VARCHAR(64) UNIQUE,
    status VARCHAR(24) NOT NULL DEFAULT 'Pending'
        CHECK (status IN ('Pending', 'Under Review', 'Planned', 'Implemented', 'Rejected')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_feature_suggestions_status_created
    ON public.feature_suggestions (status, created_at DESC);

-- User Feedback & In-App Ratings (Rate Us & Feedback form)
CREATE TABLE IF NOT EXISTS public.user_feedback (
    id BIGSERIAL PRIMARY KEY,
    user_id VARCHAR(64),
    rating INT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    message TEXT NOT NULL DEFAULT '',
    client_request_id VARCHAR(64) UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_user_feedback_created
    ON public.user_feedback (created_at DESC);
