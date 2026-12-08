-- One row per game: game-level attributes pulled out of the raw event JSON.

with source as (

    select * from {{ source('espn', 'espn_nba_events') }}

),

renamed as (

    select
        event_id                                                        as game_id,
        game_date,
        try_to_timestamp_ntz(raw:date::string, 'YYYY-MM-DD"T"HH24:MI"Z"') as start_time_utc,
        raw:name::string                                                as game_name,
        raw:shortName::string                                           as game_short_name,
        raw:season.year::int                                            as season_year,
        raw:season.type::int                                            as season_type_id,
        raw:season.slug::string                                         as season_type,
        raw:status.type.name::string                                    as status,
        raw:status.type.completed::boolean                              as is_completed,
        raw:competitions[0].venue.fullName::string                      as venue_name,
        raw:competitions[0].venue.address.city::string                  as venue_city,
        raw:competitions[0].venue.address.state::string                 as venue_state,
        raw:competitions[0].attendance::int                             as attendance,
        raw:competitions[0].neutralSite::boolean                        as is_neutral_site,
        _loaded_at
    from source

)

select * from renamed
