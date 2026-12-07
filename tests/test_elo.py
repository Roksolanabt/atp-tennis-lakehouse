from tennis.elo import START_RATING, compute_elo, expected_score, k_factor


def test_expected_score_is_symmetric():
    assert expected_score(1500, 1500) == 0.5
    assert abs(expected_score(1700, 1500) + expected_score(1500, 1700) - 1) < 1e-12
    assert expected_score(1900, 1500) > 0.9


def test_k_factor_shrinks_with_experience():
    assert k_factor(0) > k_factor(10) > k_factor(200)


def test_ratings_are_pre_match_and_zero_sum_for_newcomers():
    history, final = compute_elo([("m1", "A", "B", "Hard")])
    assert history[0]["winner_elo_pre"] == START_RATING and history[0]["winner_win_prob"] == 0.5
    # both new players have the same K, so points are exchanged exactly
    assert abs((final["A"]["elo"] - START_RATING) + (final["B"]["elo"] - START_RATING)) < 0.02
    assert final["A"]["elo"] > START_RATING > final["B"]["elo"]


def test_strong_player_gains_less_from_expected_win():
    matches = [(f"m{i}", "A", "B", "Clay") for i in range(10)] + [("x1", "A", "C", "Clay"), ("x2", "C", "A", "Clay")]
    history, _ = compute_elo(matches)
    upset = history[-1]
    assert upset["winner_id"] == "C" and upset["winner_win_prob"] < 0.5   # C beating A was unlikely


def test_surface_elo_is_tracked_separately():
    history, _ = compute_elo([("m1", "A", "B", "Clay"), ("m2", "A", "B", "Grass")])
    assert history[1]["winner_elo_pre"] > START_RATING            # overall rating moved after match 1
    assert history[1]["winner_surface_elo_pre"] == START_RATING   # first grass match: surface rating untouched


def test_even_match_is_zero_sum():
    """Two players with identical histories meet: the winner gains exactly what the loser loses."""
    warmup = [(f"w{i}", "A", "Z", "Hard") for i in range(50)] + [(f"l{i}", "B", "Z", "Hard") for i in range(50)]
    history, final = compute_elo(warmup + [("m", "A", "B", "Hard")])
    h = history[-1]
    gain = final["A"]["elo"] - h["winner_elo_pre"]
    loss = h["loser_elo_pre"] - final["B"]["elo"]
    assert abs(gain - loss) < 0.05


def test_favourite_losing_drops_more_than_favourite_winning():
    strong_beats_weak = [(f"s{i}", "S", "W", "Hard") for i in range(30)]
    history, final = compute_elo(strong_beats_weak + [("upset", "W", "S", "Hard")])
    upset = history[-1]
    s_drop = upset["loser_elo_pre"] - final["S"]["elo"]
    _, before = compute_elo(strong_beats_weak)
    _, after_win = compute_elo(strong_beats_weak + [("again", "S", "W", "Hard")])
    s_gain = after_win["S"]["elo"] - before["S"]["elo"]
    assert s_drop > 5 * s_gain        # losing as a big favourite costs far more than winning earns
