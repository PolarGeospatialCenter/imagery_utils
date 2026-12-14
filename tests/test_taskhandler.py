import os, sys

__test_dir__ = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.dirname(__test_dir__))
testdata_dir = os.path.join(__test_dir__, 'testdata')

from lib import taskhandler


class TestConvertArgs:
    
    def setup_method(self):
        self.args = Args()
    
    def test_args(self):
        positional_arg_keys = ['positional']
        arg_keys_to_remove = ['toremove', 'to_remove']
        arg_str = taskhandler.convert_optional_args_to_string(self.args, positional_arg_keys, arg_keys_to_remove)
        assert '--tuple "item1" "item2"' in arg_str
        assert '--list "item1" "item2"' in arg_str
        assert '--boolean' in arg_str
        assert '--multi-word-key "multi-word-key"' in arg_str
        assert 'positional' not in arg_str
        assert 'toremove' not in arg_str
        assert 'to-remove' not in arg_str
        assert 'to_remove' not in arg_str
        
        
class Args(object):
    def __init__(self):
        self.boolean = True
        self.multi_word_key = "multi-word-key"
        self.list = ['item1', 'item2']
        self.tuple = ('item1', 'item2')
        self.positional = 'positional'
        self.toremove = 'removed'
        self.to_remove = 'removed'
