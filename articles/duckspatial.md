# Benchmark: duckdbspatial

The wonderful [`{duckspatial}`](https://cidree.github.io/duckspatial/) R
package, which delegates operations to [DuckDB](https://duckdb.org/),
has published benchmarks for its operations.

This article compares
[geoarrowrs](https://josiahparry.github.io/geoarrowrs/) implementations
to [sf](https://r-spatial.github.io/sf/) and
[duckspatial](https://cidree.github.io/duckspatial/) by recreating the
benchmark but including geoarrow-rs.

See the original [duckspatial
benchmark](https://cidree.github.io/duckspatial/articles/benchmark.html).

This version of the benchmark compares the performance of:

- duckspatial
- [{sedonadb}](https://github.com/apache/sedona-db/tree/main/r/sedonadb)
- geoarrowrs

### The earth is a sphere not a plane

~~One issue with the duckspatial benchmark is that it calculates
**incorrect** distances.~~ [sf](https://r-spatial.github.io/sf/)
delegates to [s2](https://r-spatial.github.io/s2/) for very accurate
spherical distance calculations, and pays for that accuracy in speed.

Edit: as of duckspatial v1.4.0 it uses haversine distances 🥳

If you use planar distance from Jakarta to New York, you measure the
distance *through* the earth.

![Five log-log panels, one per operation, of elapsed seconds against
input size. geoarrowrs is the lowest line in every panel. sf is the
highest. duckspatial sits between them and is flat from 100,000 to one
million rows, where its fixed startup cost dominates the
timing.](duckspatial_files/figure-html/unnamed-chunk-2-1.png)

Elapsed seconds by input size. Both axes are on a log scale.

|             |                         |
|:------------|:------------------------|
| sysname     | Darwin                  |
| release     | 25.5.0                  |
| machine     | arm64                   |
| nodename    | josi-mini-m4-pro.local  |
| cores       | 14                      |
| r           | 4.6.1                   |
| geoarrowrs  | 0.0.0.9000              |
| sf          | 1.1.2                   |
| duckspatial | 1.4.0                   |
| duckdb      | 2.0.1                   |
| run_at      | 2026-12-03 08:46:26 PST |

| op         | n         | duckspatial | geoarrowrs | geoarrowrs (geodesic) | sedonadb |
|:-----------|:----------|------------:|-----------:|----------------------:|---------:|
| join       | 100,000   |      0.0758 |     0.0166 |                    NA |   0.0141 |
| join       | 1,000,000 |      0.2610 |     0.0757 |                    NA |   0.0902 |
| join       | 3,000,000 |      0.8124 |     0.2125 |                    NA |   0.2546 |
| join       | 5,000,000 |      1.7632 |     0.3538 |                    NA |   0.4262 |
| filter     | 100,000   |      0.0477 |     0.0108 |                    NA |   0.0143 |
| filter     | 1,000,000 |      0.2926 |     0.0703 |                    NA |   0.0974 |
| filter     | 3,000,000 |      0.8165 |     0.1983 |                    NA |   0.2656 |
| filter     | 5,000,000 |      1.3382 |     0.3303 |                    NA |   0.4298 |
| intersects | 100,000   |      0.0665 |     0.0050 |                    NA |   0.0149 |
| intersects | 1,000,000 |      0.4875 |     0.0333 |                    NA |   0.0995 |
| intersects | 3,000,000 |      1.4504 |     0.0970 |                    NA |   0.2834 |
| intersects | 5,000,000 |      2.3675 |     0.1573 |                    NA |   0.4470 |
| dissolve   | 100,000   |      0.0424 |     0.0100 |                    NA |   0.0087 |
| dissolve   | 1,000,000 |      0.3321 |     0.0773 |                    NA |   0.0668 |
| dissolve   | 3,000,000 |      1.0858 |     0.2333 |                    NA |   0.1948 |
| dissolve   | 5,000,000 |      1.7433 |     0.4118 |                    NA |   0.3421 |
| distance   | 1,000     |      0.1256 |     0.0039 |                0.0389 |   0.0067 |
| distance   | 5,000     |      2.3110 |     0.0937 |                0.9710 |   0.0609 |
| distance   | 10,000    |      9.2260 |     0.3916 |                3.9630 |   1.1063 |

### Shared setup

    bench/duckspatial/setup.R

``` r

library(arrow)
library(dplyr)
library(nanoarrow)
library(sf)
library(geoarrowrs)

SIZES <- as.numeric(strsplit(
  Sys.getenv("DUCKSPATIAL_BENCH_SIZES", "1e5,1e6,3e6,5e6"),
  ",",
  fixed = TRUE
)[[1]])
SEED <- 27
CACHE <- Sys.getenv(
  "DUCKSPATIAL_BENCH_DATA",
  tools::R_user_dir("geoarrowrs", "cache")
)

REPS <- as.integer(Sys.getenv("DUCKSPATIAL_BENCH_REPS", "15"))
HAS_DUCKSPATIAL <- requireNamespace("duckspatial", quietly = TRUE)
HAS_SEDONADB <- requireNamespace("sedonadb", quietly = TRUE)

if (HAS_SEDONADB) {
  library(sedonadb)
}

make_points <- function(n) {
  data.frame(
    id = 1:n,
    x = runif(n, min = -180, max = 180),
    y = runif(n, min = -90, max = 90),
    value = rnorm(n, mean = 100, sd = 15),
    category = sample(c("A", "B", "C", "D"), n, replace = TRUE)
  ) |>
    st_as_sf(coords = c("x", "y"), crs = 4326)
}

make_polygons <- function(n = 10000) {
  polys <- vector("list", n)
  for (i in seq_len(n)) {
    cx <- runif(1, min = -170, max = 170)
    cy <- runif(1, min = -80, max = 80)
    w <- runif(1, min = 0.5, max = 3)
    h <- runif(1, min = 0.5, max = 3)
    polys[[i]] <- st_polygon(list(cbind(
      c(cx - w / 2, cx + w / 2, cx + w / 2, cx - w / 2, cx - w / 2),
      c(cy - h / 2, cy - h / 2, cy + h / 2, cy + h / 2, cy - h / 2)
    )))
  }

  st_sf(
    poly_id = seq_len(n),
    region = sample(c("North", "South", "East", "West"), n, replace = TRUE),
    population = sample(1000:1000000, n, replace = TRUE),
    geometry = st_sfc(polys, crs = 4326)
  )
}

cached <- function(name, make) {
  dir.create(CACHE, showWarnings = FALSE, recursive = TRUE)
  path <- file.path(CACHE, paste0(name, ".rds"))
  if (!file.exists(path)) {
    saveRDS(withr::with_seed(SEED, make()), path)
  }
  readRDS(path)
}

points_sf <- function(n) {
  cached(paste0("points-", format(n, scientific = FALSE)), \() make_points(n))
}

polygons_sf <- function() cached("polygons", make_polygons)

as_ga_frame <- function(x) {
  out <- st_drop_geometry(x)
  out$geometry <- geoarrow::as_geoarrow_vctr(st_geometry(x))
  out
}

ddbs_rows <- function(x) pull(count(x), n)

bench <- function(op, n, pkg, expr, rows) {
  work <- substitute(expr)
  count <- substitute(rows)
  caller <- parent.frame()
  log <- Sys.getenv("DUCKSPATIAL_BENCH_LOG", "")
  seconds <- numeric(REPS)
  n_rows <- NA_integer_

  for (rep in seq_len(REPS)) {
    t0 <- Sys.time()
    eval(work, caller)
    seconds[rep] <- as.numeric(Sys.time() - t0, units = "secs")
    if (rep == 1L) {
      n_rows <- eval(count, caller)
    }

    if (nzchar(log)) {
      started <- file.exists(log)
      write.table(
        data.frame(
          op,
          n = as.integer(n),
          pkg,
          rep,
          seconds = round(seconds[rep], 4),
          rows = n_rows
        ),
        log,
        append = started,
        col.names = !started,
        row.names = FALSE,
        sep = ",",
        qmethod = "double"
      )
    }
  }

  cat(sprintf(
    "%-10s n = %-9s %-22s %7.2fs median (%.2f-%.2f)  %s rows\n",
    op,
    format(n, scientific = FALSE),
    pkg,
    median(seconds),
    min(seconds),
    max(seconds),
    format(n_rows, big.mark = ",")
  ))

  invisible(gc())
}
```

### Connect

    bench/duckspatial/connect.R

``` r

source("bench/duckspatial/setup.R")

if (HAS_DUCKSPATIAL) {
  two <- points_sf(2)

  bench(
    "connect",
    2,
    "duckspatial",
    out <- duckspatial::ddbs_intersects(two, two, quiet = TRUE),
    ddbs_rows(out)
  )

  bench(
    "connect",
    2,
    "duckspatial (second call)",
    out <- duckspatial::ddbs_intersects(two, two, quiet = TRUE),
    ddbs_rows(out)
  )
}
```

### Join

    bench/duckspatial/join.R

``` r

source("bench/duckspatial/setup.R")

polys <- polygons_sf()
polys_ga <- as_ga_frame(polys)

for (n in SIZES) {
  pts <- points_sf(n)

  bench(
    "join",
    n,
    "geoarrowrs",
    out <- ga_join(as_ga_frame(pts), polys_ga, ga_sparse_within, left = FALSE),
    out$num_rows
  )

  if (HAS_DUCKSPATIAL) {
    bench(
      "join",
      n,
      "duckspatial",
      out <- duckspatial::ddbs_join(pts, polys, join = "within", quiet = TRUE),
      ddbs_rows(out)
    )
  }

  if (HAS_SEDONADB) {
    bench(
      "join",
      n,
      "sedonadb",
      {
        sd_to_view(as_sedonadb_dataframe(pts), "pts", overwrite = TRUE)
        sd_to_view(as_sedonadb_dataframe(polys), "polys", overwrite = TRUE)
        out <- sd_compute(sd_sql(
          "SELECT a.*, b.poly_id, b.region, b.population
           FROM pts a JOIN polys b ON ST_Within(a.geometry, b.geometry)"
        ))
      },
      sd_count(out)
    )
  }
}
```

### Filter

    bench/duckspatial/filter.R

``` r

source("bench/duckspatial/setup.R")

polys <- polygons_sf()
polys_ga <- as_ga_frame(polys)

for (n in SIZES) {
  pts <- points_sf(n)

  bench(
    "filter",
    n,
    "geoarrowrs",
    out <- ga_filter(as_ga_frame(pts), polys_ga),
    out$num_rows
  )

  if (HAS_DUCKSPATIAL) {
    bench(
      "filter",
      n,
      "duckspatial",
      out <- duckspatial::ddbs_filter(pts, polys, quiet = TRUE),
      ddbs_rows(out)
    )
  }

  if (HAS_SEDONADB) {
    bench(
      "filter",
      n,
      "sedonadb",
      {
        sd_to_view(as_sedonadb_dataframe(pts), "pts", overwrite = TRUE)
        sd_to_view(as_sedonadb_dataframe(polys), "polys", overwrite = TRUE)
        out <- sd_compute(sd_sql(
          "SELECT a.* FROM pts a
           WHERE EXISTS (
             SELECT 1 FROM polys b WHERE ST_Intersects(a.geometry, b.geometry)
           )"
        ))
      },
      sd_count(out)
    )
  }
}
```

### Intersects

    bench/duckspatial/intersects.R

``` r

source("bench/duckspatial/setup.R")

polys <- polygons_sf()
polys_ga <- geoarrow::as_geoarrow_array(st_geometry(polys))

for (n in SIZES) {
  pts <- points_sf(n)

  bench(
    "intersects",
    n,
    "geoarrowrs",
    out <- ga_sparse_intersects(
      geoarrow::as_geoarrow_array(st_geometry(pts)),
      polys_ga
    ),
    out$length
  )

  if (HAS_DUCKSPATIAL) {
    bench(
      "intersects",
      n,
      "duckspatial",
      out <- duckspatial::ddbs_intersects(pts, polys, quiet = TRUE),
      ddbs_rows(out)
    )
  }

  if (HAS_SEDONADB) {
    bench(
      "intersects",
      n,
      "sedonadb",
      {
        sd_to_view(as_sedonadb_dataframe(pts), "pts", overwrite = TRUE)
        sd_to_view(as_sedonadb_dataframe(polys), "polys", overwrite = TRUE)
        out <- sd_compute(sd_sql(
          "SELECT a.id, b.poly_id
           FROM pts a JOIN polys b ON ST_Intersects(a.geometry, b.geometry)"
        ))
      },
      sd_count(out)
    )
  }
}
```

### Dissolve

    bench/duckspatial/dissolve.R

``` r

source("bench/duckspatial/setup.R")

for (n in SIZES) {
  pts <- points_sf(n)

  bench(
    "dissolve",
    n,
    "geoarrowrs",
    {
      tbl <- as_arrow_table(as_ga_frame(pts))
      out <- ga_collect_agg(
        as_nanoarrow_array(tbl$geometry),
        by = as_nanoarrow_array(tbl$category)
      )
    },
    out$length
  )

  if (HAS_DUCKSPATIAL) {
    bench(
      "dissolve",
      n,
      "duckspatial",
      out <- duckspatial::ddbs_union_agg(pts, by = "category", quiet = TRUE),
      ddbs_rows(out)
    )
  }

  if (HAS_SEDONADB) {
    bench(
      "dissolve",
      n,
      "sedonadb",
      {
        sd_to_view(as_sedonadb_dataframe(pts), "pts", overwrite = TRUE)
        out <- sd_compute(sd_sql(
          "SELECT category, ST_Collect_Agg(geometry) AS geometry
           FROM pts GROUP BY category"
        ))
      },
      sd_count(out)
    )
  }
}
```

### Distance

    bench/duckspatial/distance.R

``` r

source("bench/duckspatial/setup.R")

for (n in c(1000, 5000, 10000)) {
  pts <- points_sf(n)
  geom <- geoarrow::as_geoarrow_array(st_geometry(pts))

  bench(
    "distance",
    n,
    "geoarrowrs",
    out <- ga_cross_distance(geom, geom, "haversine"),
    out$length
  )

  bench(
    "distance",
    n,
    "geoarrowrs (geodesic)",
    out <- ga_cross_distance(geom, geom, "geodesic"),
    out$length
  )

  if (HAS_DUCKSPATIAL) {
    bench(
      "distance",
      n,
      "duckspatial",
      out <- duckspatial::ddbs_distance(pts, pts, quiet = TRUE),
      ddbs_rows(out)
    )
  }

  if (HAS_SEDONADB) {
    bench(
      "distance",
      n,
      "sedonadb",
      {
        sd_to_view(as_sedonadb_dataframe(pts), "pts", overwrite = TRUE)
        out <- sd_compute(sd_sql(
          "SELECT ST_Distance(a.geometry, b.geometry) AS distance
           FROM pts a CROSS JOIN pts b"
        ))
      },
      sd_count(out)
    )
  }
}
```
