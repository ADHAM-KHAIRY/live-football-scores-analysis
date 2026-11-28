"""
Creates data/football_events.csv - the dataset of this project.

It simulates one league season (20 teams, 380 matches). Each row is one match
event: a goal, a yellow card, a red card or a substitution.
The rows are then made DIRTY on purpose, so the NiFi step has real cleaning to do.

Run:  python3 data/generate_data.py      (same output every time: fixed seed)
"""

import csv
import random
from datetime import date, timedelta

random.seed(7)

TEAMS = [
    "Arsenal", "Aston Villa", "Bournemouth", "Brentford", "Brighton", "Burnley", "Chelsea",
    "Crystal Palace", "Everton", "Fulham", "Leeds United", "Liverpool", "Manchester City",
    "Manchester United", "Newcastle United", "Nottingham Forest", "Sunderland",
    "Tottenham Hotspur", "West Ham United", "Wolverhampton Wanderers",
]
# short names that some rows use instead of the full name
ALIASES = {
    "Manchester United": "Man Utd", "Manchester City": "Man City", "Tottenham Hotspur": "Spurs",
    "Wolverhampton Wanderers": "Wolves", "Newcastle United": "Newcastle", "West Ham United": "West Ham",
}
# different ways the same event type is written
SPELLINGS = {
    "goal": ["Goal", "GOAL", "G"],
    "yellow_card": ["Yellow Card", "yellow", "YC"],
    "red_card": ["Red Card", "RED", "RC"],
    "substitution": ["Substitution", "SUB", "sub"],
}
FIRST_NAMES = ["Adam", "Ben", "Carlos", "Daniel", "Elias", "Felix", "Gabriel", "Hugo", "Ivan", "Jonas",
               "Karim", "Leo", "Marco", "Nico", "Omar", "Pablo", "Rafael", "Samir", "Tomas", "Victor"]
LAST_NAMES = ["Alvarez", "Becker", "Costa", "Dalton", "Eriksen", "Fischer", "Garcia", "Hansen", "Ibrahim",
              "Jensen", "Kovac", "Lopez", "Moreno", "Novak", "Olsen", "Petrov", "Ramos", "Silva", "Torres", "Weber"]
COLUMNS = ["event_id", "match_id", "match_date", "home_team", "away_team",
           "team", "event_type", "minute", "player", "assist_player"]

# 15 made-up players per team
all_names = [f"{first} {last}" for first in FIRST_NAMES for last in LAST_NAMES]
random.shuffle(all_names)
SQUADS = {team: all_names[i * 15:(i + 1) * 15] for i, team in enumerate(TEAMS)}


def fixtures():
    """38 rounds of 10 matches: every team plays every other team home and away."""
    teams = TEAMS[:]
    random.shuffle(teams)
    rounds = []
    for r in range(19):
        pairs = [(teams[i], teams[19 - i]) for i in range(10)]
        rounds.append([pair if r % 2 else pair[::-1] for pair in pairs])
        teams.insert(1, teams.pop())          # rotate everyone except the first team
    return rounds + [[(away, home) for home, away in rnd] for rnd in rounds]


def play_match(match_id, match_date, home, away):
    """Go through the 90 minutes; in each minute something may happen for each team."""
    events = []
    subs_made = {home: 0, away: 0}
    for minute in range(1, 91):
        late = 1 + minute / 180                # a bit more happens late in a match
        for team, goal_chance in ((home, 0.0135), (away, 0.0100)):   # home teams score more
            happened = []
            if random.random() < goal_chance * late:
                happened.append("goal")
            if random.random() < 0.021 * late:
                happened.append("yellow_card")
            if random.random() < 0.0005 * late:
                happened.append("red_card")
            if minute > 45 and subs_made[team] < 5 and random.random() < 0.09:
                happened.append("substitution")
                subs_made[team] += 1
            for event_type in happened:
                player, assist = random.sample(SQUADS[team], 2)
                shown_minute = str(minute)
                if minute in (45, 90) and random.random() < 0.5:
                    shown_minute += f"+{random.randint(1, 5)}"      # stoppage time: 45+2
                events.append({
                    "match_id": match_id,
                    "match_date": match_date.isoformat(),
                    "home_team": home,
                    "away_team": away,
                    "team": team,
                    "event_type": event_type,
                    "minute": shown_minute,
                    "player": player,
                    "assist_player": assist if event_type == "goal" and random.random() < 0.7 else "",
                })
    return events


def make_dirty(clean_row):
    """Return a copy of the row with realistic data-quality problems."""
    row = dict(clean_row)

    # --- problems the ETL can FIX ---------------------------------------
    if random.random() < 0.25:                                   # event type spelling
        row["event_type"] = random.choice(SPELLINGS[row["event_type"]])

    for column in ("home_team", "away_team", "team"):            # team name spelling
        name, r = row[column], random.random()
        if r < 0.06 and name in ALIASES:
            row[column] = ALIASES[name]
        elif r < 0.14:
            row[column] = random.choice([name.upper(), name.lower(), f"  {name} "])

    day = date.fromisoformat(row["match_date"])                  # three date formats
    row["match_date"] = day.strftime(random.choices(["%Y-%m-%d", "%d/%m/%Y", "%b %d, %Y"], [0.7, 0.2, 0.1])[0])

    if random.random() < 0.08:                                   # 67 -> 67'
        row["minute"] += "'"

    r = random.random()                                          # player name
    if r < 0.02:
        row["player"] = random.choice(["", "N/A", "unknown"])    # missing
    elif r < 0.08:
        row["player"] = random.choice([row["player"].upper(), row["player"].lower()])

    # --- problems that CANNOT be fixed: the row must be rejected (~3%) ----
    r = random.random()
    if r < 0.006:
        row[random.choice(["event_id", "match_id"])] = ""
    elif r < 0.012:
        row["event_type"] = random.choice(["corner", "offside", "???"])
    elif r < 0.018:
        row["minute"] = random.choice(["", "-5", "130", "abc"])
    elif r < 0.024:
        row["team"] = random.choice(["", "TBD"])
    elif r < 0.030:
        row["match_date"] = random.choice(["", "32/13/2025"])
    return row


def main():
    rows = []
    first_saturday = date(2025, 8, 16)
    match_number = 0
    for week, matches in enumerate(fixtures()):
        for home, away in matches:
            match_number += 1
            match_date = first_saturday + timedelta(weeks=week, days=random.randint(0, 1))
            for event in play_match(f"M{match_number:03d}", match_date, home, away):
                event["event_id"] = f"E{len(rows) + 1:05d}"
                row = make_dirty(event)
                rows.append(row)
                if random.random() < 0.04:       # the feed sometimes sends a row twice
                    rows.append(row)

    with open("data/football_events.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to data/football_events.csv")


if __name__ == "__main__":
    main()
