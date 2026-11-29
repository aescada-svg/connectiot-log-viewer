
# ConnectIoT Log Viewer

Real-time FastAPI log viewer for ConnectIoT with `managerId` filtering, alarm rules, and auto-tailing.


## Interface

### Header and Controls
![ConnectIoT Log Viewer Header](docs/images/logheader.png)

### Log Stream View
![ConnectIoT Log Viewer Stream](docs/images/logbody.png)

### Stats View
![2-Hour Rolling 5-Minute Stats Chart](docs/images/stats.png)

## Run

``````bash
pip install fastapi uvicorn
python viewer.py
