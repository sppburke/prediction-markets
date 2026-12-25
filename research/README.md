# Research

Workspace for exploratory research, market-data studies, and strategy design for new venues
(Polymarket US, Crypto.com Exchange, and Kalshi).

- Keep experiments, notes, and analysis scripts here rather than in `platform/`, `venues/`, or
  `strategies/`.
- Large raw datasets belong under git-ignored `data/`, not in git.
- Nothing in production (`platform/`, `venues/`, `strategies/`) may depend on `research/`.
- Once a strategy is designed and ready to run, graduate its production code into
  `strategies/<strategy-name>/` and its exchange adapter into `venues/<venue-name>/`.
