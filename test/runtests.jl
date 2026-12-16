using TestItems
using TestItemRunner
@run_package_tests


@testitem "vizier catalog" begin
    using Dates
    using Unitful, UnitfulAngles, UnitfulAstro
    using VirtualObservatory: StructArray
    using DictArrays

    baseurl = "https://vizier.idia.ac.za"

    vizcat = VizierCatalog("J/ApJ/923/67/table2"; baseurl)
    c = table(vizcat)
    @test c.recno == 1:7728
    @test c[1].ID == "0003+380"
    @test c.var"nu-obs"[1] == 15.37f0u"GHz"
    @test c[2].Epoch == Date(2006, 12, 1)
    @test metadata(c.ID).description == "Source name in truncated B1950.0 coordinates"
    @test colmetadata(c, :ID) == metadata(c.ID)

    @test isequal(StructArray(vizcat), c)
    @test isequal(StructArray(DictArray(vizcat)), c)

    c = table(VizierCatalog("J/ApJ/923/67/table2", Cols([:ID, :Epoch]); baseurl))
    @test c isa StructArray
    @test length(c[1]) == 2
    @test c[1].ID == "0003+380"

    c = table(VizierCatalog("J/ApJ/923/67/table2", Cols(:ID, :Epoch); baseurl))
    @test c isa StructArray
    @test c[1] === (ID = "0003+380", Epoch = Dates.Date("2006-03-09"))

    c = table(VizierCatalog("J/ApJ/923/67/table2"; unitful=false, baseurl))
    @test c.recno == 1:7728
    @test c[1].ID == "0003+380"
    @test c.var"nu-obs"[1] == 15.37f0
    @test c[2].Epoch == Date(2006, 12, 1)

    @test_throws VirtualObservatory.VOServiceError table(VizierCatalog("J/ApJ/923/67/table2"; baseurl="$baseurl/nonexistent"))
end

@testitem "TAP vizier" begin
    using VirtualObservatory: StructArray
    using DictArrays
    using Unitful, UnitfulAngles, UnitfulAstro

    @test TAPService("https://tapvizier.cds.unistra.fr/TAPVizieR/tap") == TAPService(:vizier)

    f = download(TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """; method="GET")
    tbl_d = VirtualObservatory.VOTables.read(StructArray, f)
    f = download(TAPService(:vizier, format="CSV"), """ select top 50 * from "II/246/out" order by 2MASS """)
    @test startswith(readlines(f)[1], "RAJ2000,DEJ2000,errMaj,errMin,errPA")

    tbl = execute(TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """)
    @test isequal(tbl, tbl_d)
    @test length(tbl) == 50
    @test tbl[49].RAJ2000 == 0.0001u"°"
    @test tbl[49].DEJ2000 == 34.987617u"°"

    @test isequal(execute(StructArray, TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """), tbl)
    @test isequal(execute(DictArray, TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """) |> StructArray, tbl)

    tbl = execute(TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """; unitful=false)
    @test length(tbl) == 50
    @test tbl[49].RAJ2000 == 0.0001
    @test tbl[49].DEJ2000 == 34.987617

    tbl = execute(TAPService(:vizier), """SELECT ID, z FROM "J/ApJ/923/67/mojave19" WHERE "MOJ1.5" = 'Y'"""; method="POST")
    @test length(tbl) == 205
    @test propertynames(tbl) == (:ID, :z)

    tbl = execute(TAPService(:vizier), """ select top 50 * from "II/246/out" order by 2MASS """; MAXREC=5, unitful=false, strict=false)
    @test length(tbl) <= 5
end

@testitem "TAP vizier upload" begin
    using Unitful, UnitfulAngles, UnitfulAstro

    catalog = filter(r -> r.ID == "0003+380", table(VizierCatalog("J/ApJ/923/67/table2"); unitful=true))
    tbl = execute(TAPService(:vizier),
        """ select * from "J/ApJ/923/67/table2" inner join ids on "J/ApJ/923/67/table2".ID = TAP_UPLOAD.ids.id order by recno """;
        upload=(ids=(id=["0003+380"],),),
        unitful=true
    )
    @test length(tbl) == 10
    @test propertynames(tbl) == (propertynames(catalog)..., :id)
    @test tbl.ID == catalog.ID
    @test tbl.recno == catalog.recno
    @test tbl.Tb ≈ catalog.Tb

    tbl = execute(TAPService(:vizier),
        """ 
            select * from "J/ApJ/923/67/table2" inner join t1 on "J/ApJ/923/67/table2".recno = t1.no1 inner join t2 on "J/ApJ/923/67/table2".recno = t2.no2
        """;
        upload=(t1=(no1=[1, 2],), t2=(no2=[2, 3],)),
        unitful=true
    )
    @test tbl.recno == [2]

    mytbl = [(a=1, b="xx")]
    @test execute(TAPService(:vizier), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,)) == mytbl
end

@testitem "TAP simbad" begin
    using Unitful, UnitfulAngles, UnitfulAstro

    tbl = execute(TAPService(:simbad), """select top 5 * from basic"""; unitful=true)
    @test length(tbl) == 5
    @test tbl.ra[1] isa typeof(1.0u"°")

    mytbl = [(a=1, b="xx")]
    @test execute(TAPService(:simbad), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,)) == mytbl
end

@testitem "TAP ned" begin
    using Unitful, UnitfulAngles, UnitfulAstro

    tbl = execute(TAPService(:ned), """select top 5 * from objdir"""; unitful=true)
    @test length(tbl) == 5
    @test tbl[1].dec isa typeof(1.0u"°")

    mytbl = [(a=1, b="xx")]
    @test_throws "Uploads are not allowed" execute(TAPService(:ned), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,))
end

@testitem "TAP Gaia" begin
    tbl = execute(TAPService(:gaia), "select * from gaiadr3.gaia_source where source_id = 4295806720")
    @test length(tbl) == 1
    @test tbl[1].source_id == 4295806720
    @test tbl[1].designation == "Gaia DR3 4295806720"

    mytbl = [(a=1, b="xx")]
    @test execute(TAPService(:gaia), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,)) == mytbl

    @test_throws VirtualObservatory.VOServiceError execute(TAPService(:gaia), "select nonsense from nothing")
    @test_throws "Unknown table \"nothing\"" execute(TAPService(:gaia), "select nonsense from nothing")
    f = tempname()
    @test_throws VirtualObservatory.VOServiceError download(TAPService(:gaia), "select nonsense from nothing", f)
    @test !isfile(f)
end

@testitem "TAP cadc" begin
    tbl = execute(TAPService(:cadc), "select top 5 * from caom2.Observation")
    @test length(tbl) == 5
    @test !isempty(tbl[1].observationURI::String)

    mytbl = [(a=1, b="xx")]
    @test execute(TAPService(:cadc), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,)) == mytbl
end

@testitem "TAP cache" begin
    VirtualObservatory.with_scratch_directory(mktempdir()) do
        q = "select top 5 * from caom2.Observation order by observationURI"
        tbl = execute(TAPService(:cadc), q)
        @test isequal(tbl, execute(TAPService(:cadc), q, cache=true))
        @test isequal(tbl, execute(TAPService(:cadc), q, cache=true))
        @test isequal(tbl, execute(TAPService(:cadc), q, read_cache=false, write_cache=true))
        @test isequal(tbl, execute(TAPService(:cadc), q, cache=true))

        @test length(execute(TAPService(:cadc), q; MAXREC=2, strict=false, cache=true)) == 2
        @test length(execute(TAPService(:cadc), q; cache=true)) == 5

        f = download(TAPService(:cadc, format="csv"), q; cache=true)
        @test !occursin("<VOTABLE", read(f, String))

        @test only(execute(TAPService(:cadc), "select top 1 'a  b' as s from caom2.Observation"; cache=true)).s == "a  b"
        @test only(execute(TAPService(:cadc), "select top 1 'a b' as s from caom2.Observation"; cache=true)).s == "a b"
    end

    # mytbl = [(a=1, b="xx")]
    # tbl = execute(TAPService(:cadc), "select * from TAP_UPLOAD.my"; upload=(my=mytbl,)) == mytbl
    # @test isequal(tbl, execute(TAPService(:cadc), "select * from TAP_UPLOAD.my", upload=(my=mytbl,), cache=true))
    # @test isequal(tbl, execute(TAPService(:cadc), "select * from TAP_UPLOAD.my", upload=(my=mytbl,), cache=true))
end

@testitem "DataLink cadc" begin
    using VirtualObservatory: DataLinkService

    dl = DataLinkService(:cadc)
    @test dl.datalink_url == VirtualObservatory.URI("https://ws.cadc-ccda.hia-iha.nrc-cnrc.gc.ca/caom2ops/datalink")

    svc = VOService(:cadc)
    rows = execute(svc, """
    select top 5
        Observation.*,
        Plane.*
    FROM caom2.Plane AS Plane 
    JOIN caom2.Observation AS Observation ON Plane.obsID = Observation.obsID 
    where
    collection = 'VLASS'
    and INTERSECTS( CIRCLE('ICRS', 187.7059304, 12.39112306, 0.016666666666666666), Plane.position_bounds ) = 1
    order by Plane.publisherID
    """)
    dlt = datalink_table(svc, rows[1])
    @test only(filter(x -> x.semantics == "#this", dlt)).ID == "ivo://cadc.nrc.ca/VLASS?VLASS1.2.T14t19.J123040+123000/VLASS1.2.T14t19.J123040+123000.quicklook"
end

@testitem "vizier xmatch" begin
    using FlexiJoins
    using SkyCoords
    using Unitful, UnitfulAngles, UnitfulAstro

    tbl = [
        (name="Abc", coords=ICRSCoords(0, 0)),
        (name="Def", coords=ICRSCoords(0.5, -0.1)),
    ]

    c = VizierCatalog("I/355/gaiadr3"; unitful=false)
    J = innerjoin((; c, tbl), by_distance(identity, :coords, separation, <=(deg2rad(1/60))))
    @test length(J) == 5
    @test J[1].c.DR3Name == "Gaia DR3 2546034966433885568"
    @test J[1].c.RAdeg === 0.00943691398
    @test J.tbl[1] === tbl[1]

    # Ju = innerjoin((; c, tbl), by_distance(identity, :coords, separation, <=((1/60)u"°")))
    # @test Ju == J

    c = VizierCatalog("I/355/gaiadr3", Cols(:DR3Name, :RAdeg); unitful=true)
    J = innerjoin((; c, tbl), by_distance(identity, :coords, separation, <=(deg2rad(1/60))))
    @test length(J) == 5
    @test J[1].c === (DR3Name = "Gaia DR3 2546034966433885568", RAdeg = 0.00943691398u"°")
    @test J.tbl[1] === tbl[1]
    @test J[5].c === (DR3Name = "Gaia DR3 2467675250918702592", RAdeg = 28.63741346207u"°")
    @test J.tbl[5] === tbl[2]
end

@testitem "ADQL rendering" begin
    using VirtualObservatory: adql_table, adql_column, adql_number

    @test adql_table("basic") == "basic"
    @test adql_table("gaiadr3.gaia_source") == "gaiadr3.gaia_source"
    @test adql_table("caom2.Observation") == "caom2.Observation"
    @test adql_table("cat.sch.tbl") == "cat.sch.tbl"
    @test adql_table("public.basic") == "\"public\".basic"
    @test adql_table("J/ApJ/923/67/table2") == "\"J/ApJ/923/67/table2\""
    @test adql_table("J/A+A/1/table.dat") == "\"J/A+A/1/table.dat\""
    @test adql_table("a.b.c.d") == "\"a.b.c.d\""
    @test adql_table("a\"b") == "\"a\"\"b\""
    @test adql_table("\"x\".y") == "\"x\".y"
    @test_throws ArgumentError adql_table("")

    @test adql_column(:designation) == "designation"
    @test adql_column("RAJ2000") == "RAJ2000"
    @test adql_column(:_RAJ2000) == "\"_RAJ2000\""
    @test adql_column("MOJ1.5") == "\"MOJ1.5\""
    @test adql_column("2MASS") == "\"2MASS\""
    @test adql_column(:size) == "\"size\""
    @test adql_column(:Value) == "\"Value\""
    @test adql_column("\"x\"") == "\"x\""
    @test adql_column("ra\n") == "\"ra\n\""
    @test_throws ArgumentError adql_column("")

    @test adql_number(0.5) == "0.5"
    @test adql_number(1e-8) == "1.0e-8"
    @test adql_number(1f0 / 60) == "0.016666668"
    @test adql_number(2) == "2.0"
    @test adql_number(1 // 4) == "0.25"
    @test_throws ArgumentError adql_number(Inf)
    @test_throws ArgumentError adql_number(NaN)

    using VirtualObservatory: adql_string
    @test adql_string("gaiadr3.gaia_source") == "'gaiadr3.gaia_source'"
    @test adql_string("O'Brien") == "'O''Brien'"
    @test adql_string("") == "''"
end

@testitem "TAP_SCHEMA" begin
    for (svc, tablename, colname) in [
            (:gaia, "gaiadr3.gaia_source", "designation"),
            (:gavo, "ivoa.obscore", "obs_publisher_did"),
            (:cadc, "caom2.Observation", "observationID"),
        ]
        tap = TAPService(svc)

        T = VirtualObservatory.tables(tap)
        @test (:schema_name, :table_name, :table_type, :description, :utype) ⊆ propertynames(T)
        @test tablename ∈ T.table_name

        C = VirtualObservatory.columns(tap, tablename)
        @test (:table_name, :column_name, :description, :unit, :ucd, :utype, :datatype, :principal, :indexed, :std) ⊆ propertynames(C)
        @test all(==(tablename), C.table_name)
        @test colname ∈ C.column_name
        @test allunique(C.column_name)
        @test isequal(VirtualObservatory.columns(TAPTable(tap, tablename)), C)

        @test isempty(VirtualObservatory.columns(tap, "no.such_table'"))
    end

    svc = VOService(:cadc)
    @test isequal(VirtualObservatory.columns(svc, "caom2.Observation"), VirtualObservatory.columns(TAPService(:cadc), "caom2.Observation"))
end

@testitem "TAPTable" begin
    using VirtualObservatory: StructArray
    using DictArrays

    using VirtualObservatory: _select_query
    @test _select_query(TAPTable(TAPService(:vizier), "J/x/y")) == "SELECT * FROM \"J/x/y\""
    @test _select_query(TAPTable(TAPService(:vizier), "J/x/y", Cols(:_RAJ2000, :DEJ2000))) == "SELECT \"_RAJ2000\", DEJ2000 FROM \"J/x/y\""
    @test _select_query(TAPTable(TAPService(:gaia), "s.t", Cols([:a, "size"]))) == "SELECT a, \"size\" FROM s.t"

    @test length(StructArray(TAPTable(TAPService(:gaia), "gaiadr3.vari_classifier_definition"))) == 1
    @test propertynames(StructArray(TAPTable(TAPService(:gaia), "gaiadr3.vari_classifier_definition", Cols(:classifier_name)))) == (:classifier_name,)

    tbl = TAPTable(TAPService(:vizier), "J/ApJ/923/67/table2")
    A = StructArray(tbl)
    f = download(tbl)
    @test isequal(VirtualObservatory.VOTables.read(StructArray, f), A)
    @test isequal(StructArray(DictArray(tbl)), A)
    @test isequal(execute(StructArray, TAPService(:vizier), " select * from \"J/ApJ/923/67/table2\" "), A)
    @test isequal(execute(DictArray, TAPService(:vizier), " select * from \"J/ApJ/923/67/table2\" ") |> StructArray, A)
end

@testitem "TAP xmatch" begin
    using FlexiJoins
    using SkyCoords
    using Unitful, UnitfulAngles, UnitfulAstro

    tbl = [
        (name="Abc", coords=ICRSCoords(0, 0)),
        (name="Def", coords=ICRSCoords(0.5, -0.1)),
    ]
    gaiatbl = TAPTable(TAPService(:gaia), "gaiadr3.gaia_source")
    J = innerjoin((; tbl, gaiatbl), by_distance(:coords, identity, separation, <=(deg2rad(1/60))))
    Js = sort(J, by=x -> (x.tbl.name, x.gaiatbl.ra))
    @test length(Js) >= 4
    @test Js[1].gaiatbl.designation == "Gaia DR3 2546034966433885568"
    @test Js[1].gaiatbl.ra == 0.009436913982298727u"°"
    @test Js.tbl[1] === tbl[1]
    @test "Gaia DR3 2467675250918702592" in map(x -> x.gaiatbl.designation, Js)

    @test_throws ArgumentError innerjoin((; tbl, gaiatbl), by_distance(:coords, identity, separation, <=(Inf)))

    gaiatbl = TAPTable(TAPService(:gaia), "gaiadr3.gaia_source", Cols(:designation, :ra))
    J = innerjoin((; tbl, gaiatbl), by_distance(:coords, identity, separation, <=(deg2rad(1/60))))
    Js = sort(J, by=x -> (x.tbl.name, x.gaiatbl.ra))
    @test length(Js) >= 4
    @test Js[1].gaiatbl == (designation="Gaia DR3 2546034966433885568", ra=0.009436913982298727u"°")
    @test Js.tbl[1] === tbl[1]
    @test (designation="Gaia DR3 2467675250918702592", ra=28.637413462070434u"°") in map(x -> x.gaiatbl, Js)
end

@testitem "_" begin
    import Aqua
    Aqua.test_all(VirtualObservatory; ambiguities=false, piracies=false)
    Aqua.test_ambiguities(VirtualObservatory)

    import CompatHelperLocal as CHL
    CHL.@check()
end
