import shutil
import os, subprocess
import pytest
from osgeo import gdal

__test_dir__ = os.path.dirname(os.path.abspath(__file__))
__app_dir__ = os.path.dirname(__test_dir__)
testdata_dir = os.path.join(__test_dir__, 'testdata')


class TestNdviFunc:
    
    @pytest.fixture(autouse=True)
    def setup(self):
        
        self.scriptpath = os.path.join(__app_dir__, "pgc_ndvi.py")
        self.dstdir = os.path.join(__test_dir__, 'tmp_output')
        if not os.path.isdir(self.dstdir):
            os.makedirs(self.dstdir)
        yield
        shutil.rmtree(self.dstdir)

    def test_ndvi(self):
        
        srcdir = os.path.join(os.path.join(testdata_dir, 'ndvi', 'ortho'))
        
        cmd = 'python {} {} {} --skip-cmd-txt '.format(
            self.scriptpath,
            srcdir,
            self.dstdir,
        )
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
        se, so = p.communicate()
        # print(so)
        # print(se)
        
        for f in os.listdir(srcdir):
            if f.endswith('.tif'):
                dstfp = os.path.join(self.dstdir, f[:-4] + '_ndvi.tif')
                dstfp_xml = os.path.join(self.dstdir, f[:-4] + '_ndvi.xml')
                assert os.path.isfile(dstfp)
                assert os.path.isfile(dstfp_xml)
                ds = gdal.Open(dstfp)
                dt = ds.GetRasterBand(1).DataType
                assert dt == 6
                ds = None
                
    def test_ndvi_int16(self):
        
        srcdir = os.path.join(os.path.join(testdata_dir, 'ndvi', 'ortho'))
        
        cmd = 'python {} {} {} --skip-cmd-txt -t Int16'.format(
            self.scriptpath,
            srcdir,
            self.dstdir,
        )
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
        se, so = p.communicate()
        # print(so)
        # print(se)
        
        for f in os.listdir(srcdir):
            if f.endswith('.tif'):
                dstfp = os.path.join(self.dstdir, f[:-4] + '_ndvi.tif')
                dstfp_xml = os.path.join(self.dstdir, f[:-4] + '_ndvi.xml')
                assert os.path.isfile(dstfp)
                assert os.path.isfile(dstfp_xml)
                ds = gdal.Open(dstfp)
                dt = ds.GetRasterBand(1).DataType
                assert dt == 3
                ds = None
                
    def test_ndvi_from_pansharp(self):
        
        srcdir = os.path.join(os.path.join(testdata_dir, 'ndvi', 'pansh'))
        
        cmd = 'python {} {} {} -t Int16 --skip-cmd-txt'.format(
            self.scriptpath,
            srcdir,
            self.dstdir,
        )
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
        se, so = p.communicate()
        # print(so)
        # print(se)
        
        for f in os.listdir(srcdir):
            if f.endswith('.tif'):
                dstfp = os.path.join(self.dstdir, f[:-4] + '_ndvi.tif')
                dstfp_xml = os.path.join(self.dstdir, f[:-4] + '_ndvi.xml')
                assert os.path.isfile(dstfp)
                assert os.path.isfile(dstfp_xml)
                ds = gdal.Open(dstfp)
                dt = ds.GetRasterBand(1).DataType
                assert dt == 3
