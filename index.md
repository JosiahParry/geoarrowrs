# geoarrowrs

Josiah Parry

Fast and efficient **in memory** geospatial operations on GeoArrow
arrays.

Bindings to the [geoarrow-rs](https://geoarrow.org/geoarrow-rs/),
pure-Rust implementation of [GeoArrow](https://geoarrow.org/) with fast
“geospatial algorithms implemented by the [GeoRust
community](https://georust.org/).”[^1]

[extendr](https://extendr.rs) creates the Rust 🦀 bindings.

The [geoarrowrs](https://josiahparry.github.io/geoarrowrs/) (pronounced
“gee-oh-air-oh-arr-ess”) package provides the following:

- Data I/O readers:
  - Shapefile
  - Flatgeobuf
  - GeoJson
  - Note: use [geoarrow](https://geoarrow.org/geoarrow-r/) and
    [arrow](https://github.com/apache/arrow/) R packages for reading
    parquet.
- Triangulation (Delaunay, Earcut)
- Voronoi cells and edges
- Length
- Distance (pairwise only at the moment)
- Simplification
- Area
- Bounding Boxes
- Extremes
- Rotated rectangles
- Interpolation
- Geometry conversion
- Geometry explosion & flattening
- Affine ops

## Installation

Install the [geoarrowrs](https://josiahparry.github.io/geoarrowrs/) from
GitHub:

``` r

pak::pak("josiahparry/geoarrowrs")
```

Note that you need Rust to install it.

Visit [rustup](https://rustup.rs/) to install rust (do it, it’s fun!
believe me!).

## Usage

Note that {geoarrowrs} works with the {geoarrow} and {nanoarrow} R
packages, specifically. Additionally, I took special care to make it
work with {arrow} and its Acero / {dplyr} engines.

## What do you mean “in memory?”

Most of the work that we do with R, and frankly most programming
languages, takes place *in memory*. That means the amount of RAM your
computer has limits the amount of “stuff” (R objects, data, etc) you can
work with. Packages like [sf](https://r-spatial.github.io/sf/) and
[geos](https://paleolimbot.github.io/geos/) create and store data in
memory while working on it.

[Apache Arrow](https://arrow.apache.org/) is an efficient in-memory
representation and GeoArrow is a spatial extension to that.

Tools like [Apache Sedona](https://sedona.apache.org/) and the R package
`{sedonadb}` as well as DuckDB support working outside of the confines
of the memory of your machine by spilling to disk. There are
[limitations to
this](https://sedona.apache.org/sedonadb/latest/memory-management/#configuring-memory-limits),
however.

## Lineage

This package is a long time coming and I’m really excited to bring it to
fruition today.

[^1]: geoarrow-rs website <https://geoarrow.org/geoarrow-rs/>
