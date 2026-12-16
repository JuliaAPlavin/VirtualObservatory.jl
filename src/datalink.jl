struct DataLinkService
    service_id::String
    capability::String
    registry_url::URI
    datalink_url::URI
end

DataLinkService(service_id, capability, registry_url) =
    DataLinkService(service_id, capability, registry_url, find_capability_url(service_id, capability, registry_url))

_DATALINK_SERVICES_ARGS = Dict(
    :cadc => ("ivo://cadc.nrc.ca/caom2ops", "ivo://ivoa.net/std/DataLink#links-1.0", URI("http://www.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/reg/resource-caps")),
)
DataLinkService(service::Symbol) = DataLinkService(_DATALINK_SERVICES_ARGS[service]...)


function datalink_table(dl::DataLinkService, row; kwargs...)
    file = http_download("GET", URI(dl.datalink_url, query="ID" => row.publisherID))
    tbl = VOTables.read(file; kwargs...)
    rm(file)
    return tbl
end
    

function find_capability_url(service_uri, capability, registry_url)
    caps_url = @p let
        http_download("GET", registry_url)
        readlines()
        filter(!isempty(_) && !startswith(_, '#'))
        map(__ -> split(__, '=') |> map(strip) |> Pair(first(__), last(__)))
        Dict
        __[string(service_uri)]
        String
    end

    caps_file = http_download("GET", caps_url)
    final_url = @p let
        EzXML.readxml(caps_file)
        EzXML.root
        EzXML.findall("./*[local-name()='capability' and @standardID='$capability']")
        only
        EzXML.findall("./*[local-name()='interface']/*[local-name()='accessURL']")
        only
        EzXML.nodecontent
    end

    return URI(final_url)
end
