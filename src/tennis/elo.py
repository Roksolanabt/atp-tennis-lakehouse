"""Elo ratings for tennis players.

Elo is sequential (each match updates the ratings used by the next one), so it is computed in plain
Python over matches sorted by date — a good example of logic that does not fit a SQL aggregate.
K-factor follows the FiveThirtyEight tennis model: K = 250 / (matches_played + 5) ** 0.4,
so new players move fast and established players move slowly.
"""
from collections import defaultdict

START_RATING = 1500.0


def k_factor(matches_played: int) -> float:
    return 250.0 / (matches_played + 5) ** 0.4


def expected_score(rating_a: float, rating_b: float) -> float:
    """Probability that A beats B."""
    return 1.0 / (1.0 + 10 ** ((rating_b - rating_a) / 400.0))


def compute_elo(matches):
    """`matches`: iterable of (match_id, winner_id, loser_id, surface), already in chronological order.

    Returns a list of dicts, one per match, with both players' ratings BEFORE the match (overall and
    surface-specific) and the winner's pre-match win probability. Ratings after the last match are the
    pre-match ratings of a player's next match, or can be rebuilt from this history.
    """
    overall = defaultdict(lambda: START_RATING)
    played = defaultdict(int)
    surface_elo = defaultdict(lambda: START_RATING)          # key: (player_id, surface)
    surface_played = defaultdict(int)

    history = []
    for match_id, w, lsr, surface in matches:
        w_pre, l_pre = overall[w], overall[lsr]
        p_w = expected_score(w_pre, l_pre)

        ws, ls = (w, surface), (lsr, surface)
        ws_pre, ls_pre = surface_elo[ws], surface_elo[ls]
        p_ws = expected_score(ws_pre, ls_pre)

        history.append({
            "match_id": match_id,
            "winner_id": w,
            "loser_id": lsr,
            "winner_elo_pre": round(w_pre, 2),
            "loser_elo_pre": round(l_pre, 2),
            "winner_win_prob": round(p_w, 4),
            "winner_surface_elo_pre": round(ws_pre, 2),
            "loser_surface_elo_pre": round(ls_pre, 2),
        })

        overall[w] = w_pre + k_factor(played[w]) * (1 - p_w)
        overall[lsr] = l_pre - k_factor(played[lsr]) * (1 - p_w)   # loser expected 1 - p_w, scored 0
        played[w] += 1
        played[lsr] += 1

        if surface:
            surface_elo[ws] = ws_pre + k_factor(surface_played[ws]) * (1 - p_ws)
            surface_elo[ls] = ls_pre - k_factor(surface_played[ls]) * (1 - p_ws)
            surface_played[ws] += 1
            surface_played[ls] += 1

    final = {p: {"elo": round(r, 2), "matches": played[p]} for p, r in overall.items()}
    return history, final
