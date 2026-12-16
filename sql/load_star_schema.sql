
-- Load dimensions first

INSERT INTO analytics.dim_user
SELECT user_id, user_name, country, subscription_type
FROM public.dimuser
ON CONFLICT (user_id) DO UPDATE SET
    user_name = EXCLUDED.user_name,
    country = EXCLUDED.country,
    subscription_type = EXCLUDED.subscription_type;


INSERT INTO analytics.dim_artist
SELECT artist_id, artist_name, genre, country
FROM public.dimartist
ON CONFLICT (artist_id) DO UPDATE SET
    artist_name = EXCLUDED.artist_name,
    genre = EXCLUDED.genre,
    country = EXCLUDED.country;


INSERT INTO analytics.dim_track
SELECT track_id, track_name, artist_id, album_name, duration_sec
FROM public.dimtrack
ON CONFLICT (track_id) DO UPDATE SET
    track_name = EXCLUDED.track_name,
    artist_id = EXCLUDED.artist_id,
    album_name = EXCLUDED.album_name,
    duration_sec = EXCLUDED.duration_sec;


INSERT INTO analytics.dim_date
SELECT date_key, date, day, month, year, weekday
FROM public.dimdate
ON CONFLICT (date_key) DO UPDATE SET
    date = EXCLUDED.date,
    day = EXCLUDED.day,
    month = EXCLUDED.month,
    year = EXCLUDED.year,
    weekday = EXCLUDED.weekday;


-- Load fact table after dimensions

INSERT INTO analytics.fact_stream
SELECT
    stream_id,
    user_id,
    track_id,
    date_key,
    listen_duration,
    device_type,
    stream_timestamp
FROM public.factstream
ON CONFLICT (stream_id) DO UPDATE SET
    user_id = EXCLUDED.user_id,
    track_id = EXCLUDED.track_id,
    date_key = EXCLUDED.date_key,
    listen_duration = EXCLUDED.listen_duration,
    device_type = EXCLUDED.device_type,
    stream_timestamp = EXCLUDED.stream_timestamp;
