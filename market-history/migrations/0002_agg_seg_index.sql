-- Market Insights reads one segment over many periods; the primary key leads with period.
CREATE INDEX IF NOT EXISTS idx_agg_seg ON agg_period (grain, seg, period);
