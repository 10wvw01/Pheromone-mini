package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
)

const ConfigCanonicalizerVersion = 1

type canonicalAppSet struct {
	CanonicalizerVersion int            `json:"canonicalizer_version"`
	Apps                 []canonicalApp `json:"apps"`
}

type canonicalApp struct {
	AppName       string                `json:"app_name"`
	Description   string                `json:"description"`
	Version       string                `json:"version"`
	ResourceProbe Domain                `json:"resource_probe"`
	Functions     []canonicalFunction   `json:"functions"`
	Dependencies  []canonicalDependency `json:"dependencies"`
}

type canonicalFunction struct {
	FuncName    string            `json:"func_name"`
	SOName      string            `json:"so_name"`
	Description string            `json:"description"`
	Version     string            `json:"version"`
	Resource    canonicalResource `json:"resource"`
}

type canonicalResource struct {
	CPUCores    float64              `json:"cpu_cores"`
	MemoryMB    uint64               `json:"memory_mb"`
	GPU         canonicalGPUResource `json:"gpu"`
	DiskMB      uint64               `json:"disk_mb"`
	NetworkMbps uint64               `json:"network_mbps"`
}

type canonicalGPUResource struct {
	Required    bool   `json:"required"`
	DeviceCount uint32 `json:"device_count"`
	MemoryMB    uint64 `json:"memory_mb"`
}

type canonicalFunctionRef struct {
	SOName   string `json:"so_name"`
	FuncName string `json:"func_name"`
}

type canonicalDependency struct {
	Source      canonicalFunctionRef `json:"source"`
	Target      canonicalFunctionRef `json:"target"`
	Bucket      string               `json:"bucket"`
	Key         string               `json:"key"`
	InputMode   string               `json:"input_mode"`
	TriggerName string               `json:"trigger_name"`
}

// AppConfigDigest loads, validates and hashes a set of app.json files. File
// paths and source formatting are intentionally excluded from the digest.
// AppConfigDigest 读取应用配置并计算整体摘要。
// 参数：paths 为待处理的路径列表。
// 返回：规范化应用配置的 SHA-256 摘要及加载错误。
func AppConfigDigest(paths []string) (string, error) {
	if len(paths) == 0 {
		return "", errors.New("app config path set must not be empty")
	}
	apps := make([]*App, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read app config %q: %w", path, err)
		}
		app, err := Parse(data)
		if err != nil {
			return "", fmt.Errorf("parse app config %q: %w", path, err)
		}
		apps = append(apps, app)
	}
	return DigestApps(apps)
}

// DigestApps computes the canonical SHA-256 digest shared by Node and Local.
// It sorts all map-derived collections and ignores JSON source array order.
// DigestApps 生成一组应用配置的确定性摘要。
// 参数：apps 为一组 *App。
// 返回：排序并规范化后的应用集合摘要，以及规范化或编码错误。
func DigestApps(apps []*App) (string, error) {
	if len(apps) == 0 {
		return "", errors.New("app set must not be empty")
	}
	canonical := canonicalAppSet{CanonicalizerVersion: ConfigCanonicalizerVersion}
	seenApps := make(map[string]struct{}, len(apps))
	for _, app := range apps {
		if app == nil || app.Name == "" {
			return "", errors.New("app set contains nil or unnamed App")
		}
		if _, exists := seenApps[app.Name]; exists {
			return "", fmt.Errorf("duplicate app_name %q in app set", app.Name)
		}
		seenApps[app.Name] = struct{}{}
		canonical.Apps = append(canonical.Apps, canonicalizeApp(app))
	}
	sort.Slice(canonical.Apps, func(i, j int) bool {
		return canonical.Apps[i].AppName < canonical.Apps[j].AppName
	})
	body, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("marshal canonical app config: %w", err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

// canonicalizeApp 转换应用为用于计算摘要的规范形式。
// 参数：app 为指向 App 的引用。
// 返回：用于序列化并计算摘要的应用表示。
func canonicalizeApp(app *App) canonicalApp {
	out := canonicalApp{
		AppName: app.Name, Description: app.Description, Version: app.Version,
		ResourceProbe: app.Domain,
	}
	for _, fn := range app.Functions {
		r := fn.Resource
		out.Functions = append(out.Functions, canonicalFunction{
			FuncName: fn.FuncName, SOName: fn.SOName, Description: fn.Description, Version: fn.Version,
			Resource: canonicalResource{
				CPUCores: r.CPUCores, MemoryMB: r.MemoryMB,
				GPU:    canonicalGPUResource{Required: r.GPU.Required, DeviceCount: r.GPU.DeviceCount, MemoryMB: r.GPU.MemoryMB},
				DiskMB: r.DiskMB, NetworkMbps: r.NetworkMbps,
			},
		})
	}
	sort.Slice(out.Functions, func(i, j int) bool {
		if out.Functions[i].FuncName != out.Functions[j].FuncName {
			return out.Functions[i].FuncName < out.Functions[j].FuncName
		}
		return out.Functions[i].SOName < out.Functions[j].SOName
	})
	for source, actions := range app.Direct {
		for _, action := range actions {
			out.Dependencies = append(out.Dependencies, canonicalDependency{
				Source:    canonicalFunctionRef{SOName: source.SOName, FuncName: source.FuncName},
				Target:    canonicalFunctionRef{SOName: action.Function.SOName, FuncName: action.Function.FuncName},
				InputMode: "DIRECT",
			})
		}
	}
	for bucket, rules := range app.Buckets {
		for _, rule := range rules {
			mode := "BY_NAME"
			if rule.Key == "" {
				mode = "IMMEDIATE"
			}
			out.Dependencies = append(out.Dependencies, canonicalDependency{
				Target: canonicalFunctionRef{SOName: rule.Action.Function.SOName, FuncName: rule.Action.Function.FuncName},
				Bucket: bucket, Key: rule.Key, InputMode: mode, TriggerName: rule.Name,
			})
		}
	}
	sort.Slice(out.Dependencies, func(i, j int) bool {
		a, b := out.Dependencies[i], out.Dependencies[j]
		switch {
		case a.Source.SOName != b.Source.SOName:
			return a.Source.SOName < b.Source.SOName
		case a.Source.FuncName != b.Source.FuncName:
			return a.Source.FuncName < b.Source.FuncName
		case a.Target.SOName != b.Target.SOName:
			return a.Target.SOName < b.Target.SOName
		case a.Target.FuncName != b.Target.FuncName:
			return a.Target.FuncName < b.Target.FuncName
		case a.Bucket != b.Bucket:
			return a.Bucket < b.Bucket
		case a.Key != b.Key:
			return a.Key < b.Key
		case a.InputMode != b.InputMode:
			return a.InputMode < b.InputMode
		default:
			return a.TriggerName < b.TriggerName
		}
	})
	return out
}
