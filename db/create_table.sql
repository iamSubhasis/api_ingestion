create table if not exists weather_hourly(
weather_time timestamp not null,
latitude numeric(5,2) not null,
longitude numeric(5,2) not null,
temperature_2m numeric(4,1) not null,
relative_humidity integer not null,
ingested_at timestamp not null default now(),

constraint weather_hourly_unique
unique(weather_time,latitude,longitude)
);
