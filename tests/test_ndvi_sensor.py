from types import SimpleNamespace
from unittest.mock import MagicMock, call

import numpy
import pytest

import pgc_ndvi
from lib.utils import Vendor


@pytest.mark.parametrize('vendor,sat,product,band_name,band_count,red,nir', [
    (Vendor.DG, 'WV02', 'M', None, 8, 5, 7),
    (Vendor.DG, 'WV03', 'S', None, 8, 5, 7),
    (Vendor.DG, 'LG01', 'M', None, 8, 5, 8),
    (Vendor.GE, 'GE01', None, 'BGRN', 4, 3, 4),
    (Vendor.GE, 'IK01', None, 'MSI', 4, 3, 4),
])
def test_sensor_band_selection(tmp_path, monkeypatch, vendor, sat, product, band_name, band_count, red, nir):
    src = tmp_path / 'source.tif'
    dst = tmp_path / 'output.tif'
    src.touch()
    args = SimpleNamespace(wd=None, outtype='Float32', save_temps=True)
    dataset = MagicMock(RasterCount=band_count, RasterXSize=1, RasterYSize=1)
    bands = {}
    for number in range(1, band_count + 1):
        raster_band = MagicMock(DataType=6)
        raster_band.GetNoDataValue.return_value = None
        raster_band.GetBlockSize.return_value = (1, 1)
        raster_band.ReadAsArray.return_value = numpy.array([[number]], dtype=numpy.float32)
        bands[number] = raster_band
    dataset.GetRasterBand.side_effect = bands.get
    output = MagicMock()
    driver = MagicMock()

    def create_output(path, *args):
        with open(path, 'wb'):
            pass
        return output

    driver.Create.side_effect = create_output
    sensor = (vendor, sat, product, band_name, None, None)
    monkeypatch.setattr(pgc_ndvi.utils, 'get_sensor', lambda *args: sensor)
    monkeypatch.setattr(pgc_ndvi.gdal, 'Open', lambda *args: dataset)
    monkeypatch.setattr(pgc_ndvi.gdal, 'GetDriverByName', lambda *args: driver)
    monkeypatch.setattr(pgc_ndvi.taskhandler, 'exec_cmd', MagicMock())
    assert pgc_ndvi.calc_ndvi(str(src), str(dst), args) == 0
    assert dataset.GetRasterBand.call_args_list == [call(1), call(red), call(nir)]
    written = output.GetRasterBand.return_value.WriteArray.call_args.args[0]
    assert float(written[0, 0]) == pytest.approx((nir - red) / (nir + red))


@pytest.mark.parametrize('vendor,sat,product,band_name', [
    (None, None, None, None),
    (Vendor.DG, 'WV02', 'P', None),
    (Vendor.DG, 'WV03', 'A', None),
    (Vendor.DG, 'WV03', 'C', None),
    (Vendor.GE, 'GE01', None, 'PAN'),
])
def test_unsupported_vendor_and_image_types_are_rejected(tmp_path, monkeypatch, vendor, sat, product, band_name):
    src = tmp_path / 'source.tif'
    dst = tmp_path / 'output.tif'
    src.touch()
    args = SimpleNamespace(wd=None, outtype='Float32', save_temps=True)
    sensor = (vendor, sat, product, band_name, None, None)
    open_raster = MagicMock()
    cleanup = MagicMock()
    monkeypatch.setattr(pgc_ndvi.utils, 'get_sensor', lambda *args: sensor)
    monkeypatch.setattr(pgc_ndvi.gdal, 'Open', open_raster)
    monkeypatch.setattr(pgc_ndvi, 'clean_up', cleanup)
    assert pgc_ndvi.calc_ndvi(str(src), str(dst), args) == 1
    open_raster.assert_not_called()
    cleanup.assert_called_once_with([str(src)])
    assert not dst.exists()