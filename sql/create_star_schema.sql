
-- Create an analytical schema
CREATE SCHEMA IF NOT EXISTS analytics;

-- Central fact table
CREATE TABLE IF NOT EXISTS analytics.fact_stream (
    stream_id BIGINT PRIMARY KEY,
    user_id BIGINT,
    track_id BIGINT,
    date_key INTEGER,
    listen_duration INTEGER,
    device_type VARCHAR(50),
    stream_timestamp TIMESTAMP
);

-- User dimension
CREATE TABLE IF NOT EXISTS analytics.dim_user (
    user_id BIGINT PRIMARY KEY,
    user_name VARCHAR(150),
    country VARCHAR(100),
    subscription_type VARCHAR(50)
);

-- Artist dimension
CREATE TABLE IF NOT EXISTS analytics.dim_artist (
    artist_id BIGINT PRIMARY KEY,
    artist_name VARCHAR(150),
    genre VARCHAR(100),
    country VARCHAR(100)
);

-- Track dimension
CREATE TABLE IF NOT EXISTS analytics.dim_track (
    track_id BIGINT PRIMARY KEY,
    track_name VARCHAR(200),
    artist_id BIGINT,
    album_name VARCHAR(200),
    duration_sec INTEGER
);

-- Date dimension
CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key INTEGER PRIMARY KEY,
    date DATE,
    day INTEGER,
    month INTEGER,
    year INTEGER,
    weekday VARCHAR(30)
);

-- Relationships
ALTER TABLE analytics.fact_stream
ADD CONSTRAINT fk_stream_user
FOREIGN KEY (user_id)
REFERENCES analytics.dim_user(user_id);

ALTER TABLE analytics.fact_stream
ADD CONSTRAINT fk_stream_track
FOREIGN KEY (track_id)
REFERENCES analytics.dim_track(track_id);

ALTER TABLE analytics.fact_stream
ADD CONSTRAINT fk_stream_date
FOREIGN KEY (date_key)
REFERENCES analytics.dim_date(date_key);

ALTER TABLE analytics.dim_track
ADD CONSTRAINT fk_track_artist
FOREIGN KEY (artist_id)
REFERENCES analytics.dim_artist(artist_id);
