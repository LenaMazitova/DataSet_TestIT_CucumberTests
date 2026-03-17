# Data Collection

## A project for collecting and preparing data for training LLM

### Requirements

Python version not lower than 3.8.18 pre-installed  

Clone the project.  
In the project directory, run the following commands:  
python -m venv venv  
venv\Scripts\activate  
  
In the activated environment, run the commands:  
set PYTHONWARNINGS=ignore  
python.exe -m pip install --upgrade pip  
pip install requests pyarrow  
  
In the project settings, set the Python interpreter to the path of the virtual environment's exe file  
  
Create a file creds.py or .creds.py in which to define the following variables  
(don't forget to replace the examples with your data):  
  
TESTIT_BASE_URL = "https://14.71.38.5"  
TESTIT_TOKEN = "YOUR TOKEN"  
TESTIT_PROJECT_ID = "08ee8j71-fbda-47cc-a772-b284e58509ef"  
GITLAB_TOKEN = "YOUR TOKEN"  
tests_projects = [ "https://gitlab.uuu.ru/mobile/autotests" ]  
In tests_projects, there can be several projects containing tests from the required TestIT project. 
  
### The task branch is fixed. Don't forget to change it in collect_data.py:   
GITLAB_BRANCH = "feature/tests"  
   
Run the data collection script in the terminal:  
python collect_data.py  


