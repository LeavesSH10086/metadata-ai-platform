import yaml
import os
def load_yaml(file_path):
    with open(file_path, 'r') as file:
        content = os.path.expandvars(file.read())
        data = yaml.safe_load(content)
    return data