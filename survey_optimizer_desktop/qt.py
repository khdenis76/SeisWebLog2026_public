"""Qt binding: PySide6 is preferred, PyQt5 is supported for a fallback install."""
import os
try:
    from PySide6 import QtCore,QtGui,QtWidgets
    Signal,Slot=QtCore.Signal,QtCore.Slot
    BINDING='PySide6'
except ImportError:
    from PyQt5 import QtCore,QtGui,QtWidgets
    Signal,Slot=QtCore.pyqtSignal,QtCore.pyqtSlot
    BINDING='PyQt5'
os.environ.setdefault('PYQTGRAPH_QT_LIB',BINDING)
Qt=QtCore.Qt
