package mojura

import "reflect"

func makeType[T any]() (out func() T) {
	var ref T
	typ := reflect.TypeOf(ref)
	if typ == nil {
		return makeWithoutReflect[T]
	}

	kind := typ.Kind()
	if kind != reflect.Ptr {
		return makeWithoutReflect[T]
	}

	return makeWithReflect[T](typ, kind)
}

func makeWithoutReflect[T any]() (out T) {
	return out
}

func makeWithReflect[T any](typ reflect.Type, kind reflect.Kind) func() T {
	types := getTypes(typ, kind)
	return func() (out T) {
		val := reflect.ValueOf(&out).Elem()
		for _, elemType := range types {
			created := reflect.New(elemType)
			val.Set(created)
			val = val.Elem()
		}

		return out
	}
}

func getTypes(typ reflect.Type, kind reflect.Kind) (types []reflect.Type) {
	for kind == reflect.Ptr {
		typ = typ.Elem()
		kind = typ.Kind()
		types = append(types, typ)
	}

	return types
}
