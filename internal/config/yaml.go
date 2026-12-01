// YAML-слой пакета config: чтение и разбор файла конфигурации.
// Отделён от config.go (структуры, env, валидация), чтобы формат
// хранения не был привязан к модели конфигурации.
package config

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration — time.Duration, читаемый из YAML в человекочитаемом виде
// ("5m", "100ms"). Отдельный тип нужен, чтобы не терять типобезопасность:
// поле объявляется как config.Duration, а не сырой string.
type Duration time.Duration

// UnmarshalYAML реализует yaml.Unmarshaler: узел должен быть скаляром,
// разбираемым time.ParseDuration.
func (d *Duration) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.ScalarNode {
		return fmt.Errorf("config: duration ожидается строкой вида \"300ms\" или \"5m\", получен узел другого типа (строка %d)", node.Line)
	}
	v, err := time.ParseDuration(node.Value)
	if err != nil {
		return fmt.Errorf("config: duration %q: %w", node.Value, err)
	}
	*d = Duration(v)
	return nil
}

func (d Duration) String() string { return time.Duration(d).String() }

// MarshalYAML — обратная сторона: при сериализации (если понадобится)
// Duration пишется так же человекочитаемо, как читается.
func (d Duration) MarshalYAML() (any, error) {
	return time.Duration(d).String(), nil
}

// parseYAML разбирает данные YAML-файла поверх готового cfg, перекрывая
// только явно указанные в файле ключи — дефолты остаются нетронутыми.
// Вынесено в функцию, чтобы Load не знал деталей декодера и чтобы сюда
// позже легли строгие проверки (yaml.KnownFields и т.п.) одним местом.
func parseYAML(data []byte, cfg *Config) error {
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return err
	}
	return nil
}
