package logger

import (
	"os"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// 定义全局的日志对象
var (
	Log   *zap.Logger        // 用于极速、强类型的结构化日志 (如 Log.Info("msg", zap.String("key", "val")))
	Sugar *zap.SugaredLogger // 用于灵活的、支持占位符的日志 (如 Sugar.Infof("err: %v", err))
)

// init 函数会在包导入时自动执行，提供一个默认的控制台日志
// 防止在 InitLogger 被调用前，其他包抢先打印日志导致 nil pointer panic
func init() {
	encoderConfig := zap.NewDevelopmentEncoderConfig()
	encoderConfig.EncodeTime = customTimeEncoder
	encoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder // 控制台彩色级别

	core := zapcore.NewCore(
		zapcore.NewConsoleEncoder(encoderConfig),
		zapcore.AddSync(os.Stdout),
		zapcore.DebugLevel,
	)

	Log = zap.New(core, zap.AddCaller())
	Sugar = Log.Sugar()
}

// InitLogger 初始化全局日志器，支持双端输出 (文件 + 控制台)
// 通常在 engine.StartCoreEngine() 或者 main() 最前面调用
func InitLogger(logFilePath string, isDebug bool) {
	// 1. 配置日志切割 (Lumberjack)
	hook := &lumberjack.Logger{
		Filename:   logFilePath, // 日志文件路径，如 "./logs/gullix.log"
		MaxSize:    10,          // 每个日志文件最大尺寸 (MB)
		MaxBackups: 5,           // 保留旧文件的最大个数
		MaxAge:     30,          // 保留旧文件的最大天数
		Compress:   true,        // 是否压缩/归档旧文件 (gzip)
	}

	// 2. 配置编码器
	encoderConfig := zap.NewProductionEncoderConfig()
	encoderConfig.EncodeTime = customTimeEncoder            // 可读的时间格式
	encoderConfig.EncodeLevel = zapcore.CapitalLevelEncoder // 文件中不需要颜色控制符
	encoderConfig.EncodeCaller = zapcore.ShortCallerEncoder // 记录调用的文件名和行号

	// 文件输出采用 JSON 格式，方便日后接入 ELK 或自动化分析
	fileEncoder := zapcore.NewJSONEncoder(encoderConfig)

	// 控制台输出采用人类可读的格式，并开启颜色
	consoleEncoderConfig := zap.NewDevelopmentEncoderConfig()
	consoleEncoderConfig.EncodeTime = customTimeEncoder
	consoleEncoderConfig.EncodeLevel = zapcore.CapitalColorLevelEncoder
	//consoleEncoder := zapcore.NewConsoleEncoder(consoleEncoderConfig)

	// 3. 动态调整日志级别
	var level zapcore.Level
	if isDebug {
		level = zap.DebugLevel // 开发模式：打印所有日志
	} else {
		level = zap.InfoLevel // 生产模式：忽略 Debug 级别的日志，提升性能
	}

	// 4. 合并输出引擎 (双写模式)
	core := zapcore.NewTee(
		zapcore.NewCore(fileEncoder, zapcore.AddSync(hook), level),
		//zapcore.NewCore(consoleEncoder, zapcore.AddSync(os.Stdout), level),
	)

	// 5. 生成最终的 Logger，并添加 Caller Skip (以便准确记录是哪个文件报的错)
	Log = zap.New(core, zap.AddCaller())
	Sugar = Log.Sugar()

	Sugar.Infof("系统日志模块初始化成功，输出路径: %s", logFilePath)
}

// customTimeEncoder 自定义时间格式 (比如 2026-04-17 15:04:05)
func customTimeEncoder(t time.Time, enc zapcore.PrimitiveArrayEncoder) {
	enc.AppendString(t.Format("2006-01-02 15:04:05.000"))
}

// Sync 释放缓冲，通常在程序退出 (defer) 时调用
func Sync() {
	_ = Log.Sync()
	_ = Sugar.Sync()
}
