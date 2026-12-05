CREATE TABLE IF NOT EXISTS bets (
    bet_id TEXT PRIMARY KEY,
    player_id TEXT NOT NULL,
    currency TEXT NOT NULL,
    stake NUMERIC(20, 6) NOT NULL CHECK (stake >= 0),
    win_amount NUMERIC(20, 6) NOT NULL CHECK (win_amount >= 0),
    fx_rate_used NUMERIC(20, 6) NOT NULL CHECK (fx_rate_used >= 0),
    points_awarded NUMERIC(20, 6) NOT NULL CHECK (points_awarded >= 0),
    status TEXT NOT NULL CHECK (status IN ('SETTLED', 'ROLLED_BACK')),
    settled_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_bets_player_id ON bets (player_id);

CREATE TABLE IF NOT EXISTS player_scores (
    player_id TEXT PRIMARY KEY,
    points NUMERIC(20, 6) NOT NULL CHECK (points >= 0),
    last_score_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_player_scores_leaderboard
    ON player_scores (points DESC, last_score_at ASC, player_id ASC);
