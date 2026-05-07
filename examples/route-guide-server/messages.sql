CREATE TABLE IF NOT EXISTS route_notes(
    seq_no INTEGER PRIMARY KEY AUTOINCREMENT,
    lat NUMBER,
    long NUMBER,
    msg_text TEXT
);
