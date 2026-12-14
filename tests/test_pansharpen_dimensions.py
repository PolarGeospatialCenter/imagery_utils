import os
import sys
from types import SimpleNamespace

import pytest
from osgeo import ogr

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pgc_pansharpen


@pytest.mark.parametrize(
    'resolution, expected_envelope',
    [
        (None, (0, 10, 5, 21)),
        ([1], (0, 8, 1, 21)),
        ([1, 2], (0, 8, 5, 21)),
    ],
)
def test_image_pair_snaps_intersection_to_matching_pixel_dimensions(
        tmp_path, monkeypatch, resolution, expected_envelope):
    mul = tmp_path / 'WV02_example-M1BS.tif'
    pan = tmp_path / 'WV02_example-P1BS.tif'
    pan.touch()
    extent = ogr.CreateGeometryFromWkt(
        'POLYGON ((0 0, 0 21, 11 21, 11 0, 0 0))'
    )

    def image_geometry(src_image, spatial_ref, args, return_type='extent_geom'):
        if return_type == 'extent_geom_and_res':
            return extent.Clone(), 0.5, 2
        return extent.Clone()

    monkeypatch.setattr(pgc_pansharpen.ortho_functions, 'get_image_geometry_info', image_geometry)
    pair = pgc_pansharpen.ImagePair(str(mul), None, SimpleNamespace(resolution=resolution))

    assert pair.intersection_geom.GetEnvelope() == pytest.approx(expected_envelope)
