module VirtualObservatory

using VOTables
import Tables: table
using DataPipes
import EzXML
using AccessorsExtra
using FlexiMaps
using StructArrays
using CSV
using HTTP
using URIs
import DBInterface: connect, execute
using DataAPI: Cols, All
using SQLCollections: SQLDictionary, set!
import SQLite
using Scratch

export
    VOService,
    TAPService, TAPTable,
    DataLinkService, datalink_table,
    VizierCatalog,
    table, execute, Cols, All, metadata, colmetadata

"""
`HTTP_REQUEST_OPTIONS` is a `Dict{Symbol,Any}` of keyword arguments passed to every `HTTP.request` made by `VirtualObservatory`,
for example `HTTP_REQUEST_OPTIONS[:proxy] = "http://proxy.example.com:8080"`.
Any `HTTP.request` keyword argument can be used, except for `query`, `response_stream` and `status_exception`: they are set internally.
"""
const HTTP_REQUEST_OPTIONS = Dict{Symbol, Any}()

"""
Thrown when a remote service responds with a non-2xx HTTP status.
`message` is the response body.
"""
struct VOServiceError <: Exception
    status::Int
    method::String
    url::String
    message::String
end

Base.showerror(io::IO, e::VOServiceError) = print(io, "VOServiceError: HTTP $(e.status) from $(e.method) $(e.url)\n", e.message)

"""
Perform an HTTP request and stream the response body to `path`.
Throws `VOServiceError` on a non-2xx response, leaving no file behind.
"""
function http_download(method::String, url, path=tempname(); query=nothing, body=UInt8[])
    resp = open(path, "w") do io
        HTTP.request(method, url, [], body; HTTP_REQUEST_OPTIONS..., query, response_stream=io, status_exception=false)
    end
    if !(200 <= resp.status < 300)
        message = read(path, String)
        rm(path)
        throw(VOServiceError(resp.status, method, string(url), message))
    end
    return path
end

include("TAP.jl")
include("datalink.jl")
include("vizier.jl")

struct VOService
    tap::Union{Nothing,TAPService}
    datalink::Union{Nothing,DataLinkService}
end

VOService(service::Symbol) = VOService(
    TAPService(service),
    DataLinkService(service),
)

execute(svc::VOService, args...; kwargs...) = execute(svc.tap, args...; kwargs...)
execute(T::Type, svc::VOService, args...; kwargs...) = execute(T, svc.tap, args...; kwargs...)
tables(svc::VOService; kwargs...) = tables(svc.tap; kwargs...)
columns(svc::VOService, tablename::AbstractString; kwargs...) = columns(svc.tap, tablename; kwargs...)

datalink_table(svc::VOService, args...; kwargs...) = datalink_table(svc.datalink, args...; kwargs...)

end
