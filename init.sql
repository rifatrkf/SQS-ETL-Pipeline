CREATE TABLE IF NOT EXISTS trips (
    id INTEGER PRIMARY KEY,
    mail VARCHAR(255),
    name VARCHAR(255),
    departure VARCHAR(100),
    destination VARCHAR(100),
    start_date TIMESTAMP,
    end_date TIMESTAMP
);