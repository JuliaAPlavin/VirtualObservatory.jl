struct TAPService
    baseurl::URI
    format::Union{String,Nothing}
end
TAPService(baseurl::AbstractString; format=nothing) = TAPService(URI(baseurl), format)

_TAP_SERVICES = Dict(
    :vizier => TAPService("https://tapvizier.cds.unistra.fr/TAPVizieR/tap"),
    :simbad => TAPService("https://simbad.u-strasbg.fr/simbad/sim-tap"),
    :ned => TAPService("https://ned.ipac.caltech.edu/tap"),
    :gaia => TAPService("https://gea.esac.esa.int/tap-server/tap"),
    :cadc => TAPService("https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/argus"),
    :gavo => TAPService("https://dc.g-vo.org/tap"),
)
function TAPService(service::Symbol; kwargs...)
    svc = _TAP_SERVICES[service]
    setproperties(svc; kwargs...)
end

@doc """
    TAPService(baseurl, [format="VOTABLE/TD"])
    TAPService(service::Symbol)

Handler of a service following the Virtual Observatory Table Access Protocol (TAP), as [defined](https://www.ivoa.net/documents/TAP/) by IVOA.
Instances of `TAPService` can be created by passing either a base URL of the service or a symbol corresponding to a known service:
$(@p keys(_TAP_SERVICES) |> collect |> sort |> map("`:$_`") |> join(__, ", ")).

A `TAPService` aims to follow the `DBInterface` interface, with query execution as the main feature: `execute(tap, query::String)`.

Tables and columns available at the service are listed by `VirtualObservatory.tables(tap)` and `VirtualObservatory.columns(tap, tablename)`.
""" TAPService

connect(::Type{TAPService}, args...) = TAPService(args...)

# ADQL 2.1, sections 2.1.3 and 2.1.4
const ADQL_RESERVED_WORDS = Set(split("""
    ABSOLUTE ACTION ADD ALL ALLOCATE ALTER AND ANY ARE AS ASC ASSERTION AT AUTHORIZATION AVG
    BEGIN BETWEEN BIT BIT_LENGTH BOTH BY
    CASCADE CASCADED CASE CAST CATALOG CHAR CHARACTER CHAR_LENGTH CHARACTER_LENGTH CHECK CLOSE COALESCE COLLATE
    COLLATION COLUMN COMMIT CONNECT CONNECTION CONSTRAINT CONSTRAINTS CONTINUE CONVERT CORRESPONDING COUNT CREATE
    CROSS CURRENT CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER CURSOR
    DATE DAY DEALLOCATE DECIMAL DECLARE DEFAULT DEFERRABLE DEFERRED DELETE DESC DESCRIBE DESCRIPTOR DIAGNOSTICS
    DISCONNECT DISTINCT DOMAIN DOUBLE DROP
    ELSE END END-EXEC ESCAPE EXCEPT EXCEPTION EXEC EXECUTE EXISTS EXTERNAL EXTRACT
    FALSE FETCH FIRST FLOAT FOR FOREIGN FOUND FROM FULL
    GET GLOBAL GO GOTO GRANT GROUP HAVING HOUR
    IDENTITY IMMEDIATE IN INDICATOR INITIALLY INNER INPUT INSENSITIVE INSERT INT INTEGER INTERSECT INTERVAL INTO IS ISOLATION
    JOIN KEY LANGUAGE LAST LEADING LEFT LEVEL LIKE LOCAL LOWER
    MATCH MAX MIN MINUTE MODULE MONTH
    NAMES NATIONAL NATURAL NCHAR NEXT NO NOT NULL NULLIF NUMERIC
    OCTET_LENGTH OF ON ONLY OPEN OPTION OR ORDER OUTER OUTPUT OVERLAPS
    PAD PARTIAL POSITION PRECISION PREPARE PRESERVE PRIMARY PRIOR PRIVILEGES PROCEDURE PUBLIC
    READ REAL REFERENCES RELATIVE RESTRICT REVOKE RIGHT ROLLBACK ROWS
    SCHEMA SCROLL SECOND SECTION SELECT SESSION SESSION_USER SET SIZE SMALLINT SOME SPACE SQL SQLCODE SQLERROR SQLSTATE
    SUBSTRING SUM SYSTEM_USER
    TABLE TEMPORARY THEN TIME TIMESTAMP TIMEZONE_HOUR TIMEZONE_MINUTE TO TRAILING TRANSACTION TRANSLATE TRANSLATION TRIM TRUE
    UNION UNIQUE UNKNOWN UPDATE UPPER USAGE USER USING
    VALUE VALUES VARCHAR VARYING VIEW WHEN WHENEVER WHERE WITH WORK WRITE YEAR ZONE

    ABS ACOS ASIN ATAN ATAN2 CEILING COS COT DEGREES EXP FLOOR LOG LOG10 MOD PI POWER RADIANS RAND ROUND SIN SQRT TAN TRUNCATE
    AREA BOX CENTROID CIRCLE CONTAINS COORD1 COORD2 COORDSYS DISTANCE INTERSECTS POINT POLYGON REGION
    BIGINT ILIKE IN_UNIT OFFSET TOP
    """))

_is_identifier_shaped(s) = occursin(r"\A[A-Za-z][A-Za-z0-9_]*\z", s)

function _adql_delimited(s)
    isempty(s) && throw(ArgumentError("ADQL identifier cannot be empty"))
    return "\"" * replace(s, "\"" => "\"\"") * "\""
end

_adql_identifier(s) = _is_identifier_shaped(s) && uppercase(s) ∉ ADQL_RESERVED_WORDS ? s : _adql_delimited(s)

"""
    adql_column(name)

Render a column name for an ADQL query, quoting it only where ADQL requires:
names that don't start with a letter, contain characters other than letters, digits and underscores, or are reserved words.
A name that already starts with `"` is taken as written.
"""
adql_column(name::Symbol) = adql_column(string(name))
adql_column(name::AbstractString) = startswith(name, '"') ? name : _adql_identifier(name)

"""
    adql_table(name)

Render a table name for an ADQL query.
A name of up to three dot-separated identifier-shaped parts is a `[catalog.][schema.]table` reference: each part is quoted only if it is a reserved word.
Any other name is a single table name, quoted as a whole: for example, VizieR `J/ApJ/923/67/table2`.
A name that already starts with `"` is taken as written.
"""
function adql_table(name::AbstractString)
    startswith(name, '"') && return name
    parts = split(name, '.')
    return length(parts) ≤ 3 && all(_is_identifier_shaped, parts) ?
        join(map(_adql_identifier, parts), '.') :
        _adql_delimited(name)
end

"""
    adql_number(x::Real)

Render a finite real number as an ADQL numeric literal.
"""
function adql_number(x::Real)
    isfinite(x) || throw(ArgumentError("ADQL has no literal for $x"))
    return string(float(x))
end

"""
    adql_string(s::AbstractString)

Render a string as an ADQL character literal.
"""
adql_string(s::AbstractString) = "'" * replace(s, "'" => "''") * "'"

struct TAPTable
    service::TAPService
    tablename::String
    unitful::Bool
    ra_col::String
    dec_col::String
    cols
end
TAPTable(service, tablename, cols=All(); unitful=true, ra_col="ra", dec_col="dec") = TAPTable(service, tablename, unitful, ra_col, dec_col, cols)

_select_list(::All, prefix="") = "$(prefix)*"
_select_list(cols::Cols, prefix="") = join(map(c -> prefix * adql_column(c), _colnames(cols)), ", ")

_select_query(t::TAPTable) = "SELECT $(_select_list(t.cols)) FROM $(adql_table(t.tablename))"

StructArrays.StructArray(t::TAPTable; kwargs...) = execute(StructArray, t.service, _select_query(t); kwargs...)
Base.download(t::TAPTable, path=tempname(); kwargs...) = download(t.service, _select_query(t), path; kwargs...)

"""
    VirtualObservatory.tables(tap::TAPService; kwargs...)

Tables available at the TAP service, as listed in its `TAP_SCHEMA.tables`: one row per table, with `schema_name`, `table_name`, `table_type`, `description`, `utype`, and any additional columns the service provides.

`kwargs` are passed to `execute`, for example `cache=true`.
"""
tables(tap::TAPService; kwargs...) = execute(tap, "SELECT * FROM TAP_SCHEMA.tables"; kwargs...)

"""
    VirtualObservatory.columns(tap::TAPService, tablename::AbstractString; kwargs...)
    VirtualObservatory.columns(t::TAPTable; kwargs...)

Columns of the table `tablename` at the TAP service, as listed in its `TAP_SCHEMA.columns`: one row per column, with `column_name`, `datatype`, `unit`, `ucd`, `description`, and other columns the service provides.
`tablename` must be written exactly as in the `table_name` column of `VirtualObservatory.tables(tap)`, for example `"gaiadr3.gaia_source"`.

`kwargs` are passed to `execute`, for example `cache=true`.
"""
columns(tap::TAPService, tablename::AbstractString; kwargs...) =
    execute(tap, "SELECT * FROM TAP_SCHEMA.columns WHERE table_name = $(adql_string(tablename))"; kwargs...)
columns(t::TAPTable; kwargs...) = columns(t.service, t.tablename; kwargs...)

"""    execute([restype=StructArray], tap::TAPService, query::AbstractString; MAXREC=nothing, method, kwargs...)

Execute the ADQL `query` at the specified TAP service, and return the result as a `StructArray` - a fully featured Julia table.

`MAXREC` limits the number of result rows returned by the server. When the server truncates results, an error/warning is raised (controlled by the `strict` kwarg of `VOTables.read`).

`method` specifies the HTTP method, defaulting to `"GET"` without uploads and `"POST"` with uploads.

Other `kwargs` are passed to `VOTables.read`, for example specify `unitful=true` to parse columns with units into `Unitful.jl` values.
"""
execute(tap::TAPService, query::AbstractString; upload=nothing, kwargs...) = execute(StructArray, tap, query; upload, kwargs...)
function execute(T::Type, tap::TAPService, query::AbstractString; upload=nothing, MAXREC=nothing, method::String=isnothing(upload) ? "GET" : "POST", cache=false, read_cache=cache, write_cache=cache, kwargs...)
    file = download(tap, query; upload, MAXREC, method, cache, read_cache, write_cache)
    tbl = VOTables.read(T, file; kwargs...)
    rm(file)
    return tbl
end

function Base.download(tap::TAPService, query::AbstractString, path=tempname(); upload=nothing, MAXREC=nothing, method::String=isnothing(upload) ? "GET" : "POST", cache=false, read_cache=cache, write_cache=cache)
    method in ("GET", "POST") || throw(ArgumentError("method must be \"GET\" or \"POST\""))
    isnothing(upload) || method == "POST" || throw(ArgumentError("uploads require method=\"POST\""))

    sync_url = @p tap.baseurl |> @modify(joinpath(_, "sync"), __.path)
    request_params = Pair{String,Any}[
        ["request" => "doQuery", "lang" => "ADQL", "query" => strip(query)];
        isnothing(tap.format) ? [] : ["FORMAT" => tap.format];
        isnothing(MAXREC) ? [] : ["MAXREC" => string(MAXREC)];
    ]

    if read_cache || write_cache
        if !isnothing(upload)
            error("Caching queries with uploads is not supported")
            # @warn "Caching queries with uploads relies on the uploaded data serialization. Please make sure it remains consistent."
        end
        cache_dct = @p let
            joinpath(@get_scratch!("cache"), "cache.db")
            SQLite.DB(__)
            SQLDictionary{
                @NamedTuple{sync_url::String, request_params::String},
                @NamedTuple{response::String}}(
                __, :TAP_sync_responses)
        end
        cache_key = (; sync_url=string(sync_url), request_params=escapeuri(request_params))
        if read_cache && haskey(cache_dct, cache_key)
            (;response) = cache_dct[cache_key]
            open(path, "w") do f
                write(f, response)
            end
            return path
        end
    end

    if method == "GET"
        http_download(method, sync_url, path; query=request_params)
    else
        upload_params = isnothing(upload) ? Pair{String,Any}[] : @p pairs(upload) collect flatmap() do (k, tbl)
            vot_io = IOBuffer()
            VOTables.write(vot_io, tbl)
            seekstart(vot_io)
            ["UPLOAD" => "$k,param:$k", string(k) => HTTP.Multipart("tbl.vot", vot_io, "application/x-votable+xml")]
        end
        http_download(method, sync_url, path; body=HTTP.Form([request_params; upload_params]))
    end

    if write_cache
        set!(cache_dct, cache_key, (;response=read(path, String)))
    end

    return path
end
