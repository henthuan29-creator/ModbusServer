pip install -r requirements.txt

node .\mbserver.js

cd .\ModbusSimulator\
dotnet restore
dotnet run