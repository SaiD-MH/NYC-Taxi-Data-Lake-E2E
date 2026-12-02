import subprocess
import sys
import argparse
import logging
from pathlib import Path
import time

def hdfs(*args):

    cmd = ['hdfs' , 'dfs' , *args]
    

    try:
        res = subprocess.run(cmd , check=True , capture_output=True , text=True)    
    except subprocess.CalledProcessError as error:        
        sys.exit(1)







