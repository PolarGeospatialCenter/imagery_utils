from types import SimpleNamespace
from unittest.mock import patch

import pytest
from osgeo import gdal, osr

from lib import ortho_functions as ortho
from lib.utils import ImageType


@pytest.mark.parametrize("satellite,bands,expected_rgb,expected_bgrn", [
    ("QB02", 4, "-b 3 -b 2 -b 1 ", "-b 1 -b 2 -b 3 -b 4 "),
    ("IK01", 4, "-b 3 -b 2 -b 1 ", "-b 1 -b 2 -b 3 -b 4 "),
    ("GE01", 4, "-b 3 -b 2 -b 1 ", "-b 1 -b 2 -b 3 -b 4 "),
    ("WV02", 8, "-b 5 -b 3 -b 2 ", "-b 2 -b 3 -b 5 -b 7 "),
    ("WV02", 4, "-b 3 -b 2 -b 1 ", "-b 1 -b 2 -b 3 -b 4 "),
    ("WV03", 8, "-b 5 -b 3 -b 2 ", "-b 2 -b 3 -b 5 -b 7 "),
    *[(sat, 8, "-b 5 -b 3 -b 2 ", "-b 2 -b 3 -b 5 -b 8 ")
      for sat in ("LG01", "LG02", "LG03", "LG04", "LG05", "LG06")],
])
@pytest.mark.parametrize("image_type", [ImageType.MULTI, ImageType.PANSH])
@pytest.mark.parametrize("selection", ["rgb", "bgrn"])
def test_satellite_band_selection(satellite, bands, expected_rgb, expected_bgrn, image_type, selection):
    rc, info = image_stats(satellite, bands, image_type, selection)
    assert rc == 0
    assert info.rgb_bands == (expected_rgb if selection == "rgb" else expected_bgrn)


@pytest.mark.parametrize("selection", ["rgb", "bgrn", None])
@pytest.mark.parametrize("satellite", ["WV01", "WV02"])
def test_pan_band_selection_is_unchanged(satellite, selection):
    rc, info = image_stats(satellite, 1, ImageType.PAN, selection)
    assert rc == 0
    assert info.rgb_bands == ""


@pytest.mark.parametrize("image_type", [ImageType.SWIR, ImageType.CAVIS])
@pytest.mark.parametrize("selection", ["rgb", "bgrn"])
def test_nonvisible_band_selection_is_rejected(image_type, selection):
    rc, info = image_stats("WV03", 8, image_type, selection)
    assert rc == 1
    assert info.rgb_bands == ""


@pytest.mark.parametrize("compression", ["jpeg75", "jpeg95"])
@pytest.mark.parametrize("bands,selection,expected", [
    (4, None, 0),
    (8, None, 1),
    (8, "rgb", 0),
    (8, "bgrn", 0),
])
def test_jpeg_compression_band_limit(compression, bands, selection, expected):
    rc, _ = image_stats("WV02", bands, ImageType.MULTI, selection, compression)
    assert rc == expected


@pytest.mark.parametrize("compression", ["lzw", "zstd"])
def test_lossless_compression_allows_eight_bands(compression):
    rc, _ = image_stats("WV02", 8, ImageType.MULTI, None, compression)
    assert rc == 0


def image_stats(satellite, bands, image_type, selection, compression="lzw"):
    srs = osr.SpatialReference()
    srs.ImportFromEPSG(4326)
    dataset = gdal.GetDriverByName("MEM").Create("", 10, 10, bands, gdal.GDT_Byte)
    dataset.SetProjection(srs.ExportToWkt())
    dataset.SetGeoTransform((0, 0.01, 0, 1, 0, -0.01))
    info = ortho.ImageInfo.__new__(ortho.ImageInfo)
    info.src_image = "memory"
    info.image_geom = None
    info.bands = None
    info.sat = satellite
    info.image_type = image_type
    info.epsg = 4326
    info.spatial_ref = ortho.utils.SpatialRef(4326)
    info.rgb_bands = ""
    info.stretch = "rf"
    args = SimpleNamespace(resolution=None, tap=False, rgb=selection == "rgb", bgrn=selection == "bgrn",
                           gtiff_compression=compression)
    with patch.object(ortho.gdal, "Open", return_value=dataset):
        rc = info.get_image_stats(args)
    return rc, info
