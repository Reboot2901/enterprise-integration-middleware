@echo off
cd /d "%~dp0"
if exist ".venv\Scripts\streamlit.exe" (
    ".venv\Scripts\streamlit.exe" run streamlit_app.py --server.port 8501
) else (
    streamlit run streamlit_app.py --server.port 8501
)
pause
