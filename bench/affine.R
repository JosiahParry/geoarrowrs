library(sf)
library(geoarrowrs)

set.seed(27)

# rotate 30 degrees, then shift
a <- cos(pi / 6)
b <- -sin(pi / 6)
d <- sin(pi / 6)
e <- cos(pi / 6)
xoff <- 10
yoff <- -5

sf_matrix <- matrix(c(a, b, d, e), nrow = 2)
duckspatial_matrix <- matrix(c(a, b, xoff, d, e, yoff), nrow = 2, byrow = TRUE)

conn <- duckspatial::ddbs_create_conn()

results <- bench::press(
  n = c(1e4, 1e5, 1e6),
  {
    pts <- st_as_sf(
      data.frame(x = runif(n, -180, 180), y = runif(n, -90, 90)),
      coords = c("x", "y"),
      crs = 4326
    )
    geoms <- st_geometry(pts)
    arr <- geoarrow::as_geoarrow_array(geoms)
    duckspatial::ddbs_write_table(
      conn,
      pts,
      "pts",
      overwrite = TRUE,
      quiet = TRUE
    )

    bench::mark(
      geoarrowrs = ga_affine_transform(arr, a, b, xoff, d, e, yoff),
      sf = geoms * sf_matrix + c(xoff, yoff),
      duckspatial = duckspatial::ddbs_affine(
        "pts",
        duckspatial_matrix,
        conn = conn,
        quiet = TRUE
      ),
      check = FALSE
    )
  }
)

results
