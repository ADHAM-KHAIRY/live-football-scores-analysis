// clean_event.groovy - the cleaning rules. Runs inside NiFi (processor "ExecuteScript").
//
// Input : one FlowFile = one raw event as JSON, straight from the Kafka topic football_raw
// Output: the clean event            -> relationship "success" -> topic football_clean
//         or the untouched raw event -> relationship "failure" -> topic football_rejected
//                                       (with the attribute reject_reason)

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import java.time.LocalDate
import java.time.format.DateTimeFormatter
import org.apache.nifi.processor.io.InputStreamCallback
import org.apache.nifi.processor.io.OutputStreamCallback

TEAMS = ['Arsenal', 'Aston Villa', 'Bournemouth', 'Brentford', 'Brighton', 'Burnley', 'Chelsea',
         'Crystal Palace', 'Everton', 'Fulham', 'Leeds United', 'Liverpool', 'Manchester City',
         'Manchester United', 'Newcastle United', 'Nottingham Forest', 'Sunderland',
         'Tottenham Hotspur', 'West Ham United', 'Wolverhampton Wanderers']

ALIASES = ['man utd': 'Manchester United', 'man city': 'Manchester City', 'spurs': 'Tottenham Hotspur',
           'wolves': 'Wolverhampton Wanderers', 'newcastle': 'Newcastle United', 'west ham': 'West Ham United']

EVENT_TYPES = ['goal': 'goal', 'g': 'goal',
               'yellow card': 'yellow_card', 'yellow': 'yellow_card', 'yc': 'yellow_card',
               'red card': 'red_card', 'red': 'red_card', 'rc': 'red_card',
               'substitution': 'substitution', 'sub': 'substitution']

DATE_FORMATS = ['yyyy-MM-dd', 'dd/MM/yyyy', 'MMM d, yyyy']
NO_VALUE = ['', 'n/a', 'unknown']

// "  MAN   utd " -> "man utd"
def tidy(value) {
    return (value ?: '').toString().trim().replaceAll(/\s+/, ' ').toLowerCase()
}

// "MAN UTD" -> "Manchester United" ; unknown team -> null
def cleanTeam(value) {
    def name = tidy(value)
    return ALIASES[name] ?: TEAMS.find { it.toLowerCase() == name }
}

// "SAMIR OLSEN" -> "Samir Olsen" ; "N/A" -> null
def cleanPlayer(value) {
    def name = tidy(value)
    return NO_VALUE.contains(name) ? null : name.split(' ').collect { it.capitalize() }.join(' ')
}

// "17/08/2025" or "Aug 17, 2025" -> "2025-08-17" ; not a date -> null
def cleanDate(value) {
    for (format in DATE_FORMATS) {
        try {
            return LocalDate.parse(value.toString().trim(), DateTimeFormatter.ofPattern(format, Locale.ENGLISH)).toString()
        } catch (Exception ignored) { }
    }
    return null
}

// Returns the clean event (a Map), or the reason why the row is rejected (a String).
def clean(raw) {
    if (!tidy(raw.event_id) || !tidy(raw.match_id)) return 'missing_id'

    def eventType = EVENT_TYPES[tidy(raw.event_type).replace('_', ' ')]
    if (!eventType) return 'unknown_event'

    def home = cleanTeam(raw.home_team)
    def away = cleanTeam(raw.away_team)
    def team = cleanTeam(raw.team)
    if (!team || !(team in [home, away])) return 'unknown_team'

    def minute = tidy(raw.minute) =~ /^(\d{1,3})(\+\d+)?'?$/        // 67   67'   45+2
    if (!minute.matches() || !((minute.group(1) as int) in 1..90)) return 'bad_minute'

    def matchDate = cleanDate(raw.match_date)
    if (!matchDate) return 'bad_date'

    return [
        event_id     : raw.event_id.trim(),
        match_id     : raw.match_id.trim(),
        match_date   : matchDate,
        home_team    : home,
        away_team    : away,
        team         : team,
        venue        : team == home ? 'home' : 'away',          // new column
        event_type   : eventType,
        minute       : minute.group(1) as int,                   // 45+2 -> 45
        half         : (minute.group(1) as int) <= 45 ? 1 : 2,   // new column
        player       : cleanPlayer(raw.player),
        assist_player: cleanPlayer(raw.assist_player),
    ]
}

// ---- NiFi part: take one FlowFile, clean it, send it on -------------------
def flowFile = session.get()
if (!flowFile) return

def text = ''
session.read(flowFile, { text = it.getText('UTF-8') } as InputStreamCallback)

def result
try {
    result = clean(new JsonSlurper().parseText(text))
} catch (Exception e) {
    result = 'invalid_json'
}

if (result instanceof String) {
    flowFile = session.putAttribute(flowFile, 'reject_reason', result)
    session.transfer(flowFile, REL_FAILURE)
} else {
    flowFile = session.write(flowFile, { it.write(JsonOutput.toJson(result).getBytes('UTF-8')) } as OutputStreamCallback)
    session.transfer(flowFile, REL_SUCCESS)
}
