module DictArraysExt

using DictArrays
using VirtualObservatory: VizierCatalog, TAPTable, VOTables, execute, _select_query

DictArrays.DictArray(c::VizierCatalog; kwargs...) = VOTables.read(DictArray, download(c); c.unitful, kwargs...)
DictArrays.DictArray(t::TAPTable; kwargs...) = execute(DictArray, t.service, _select_query(t); kwargs...)

end
