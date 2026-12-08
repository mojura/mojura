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

func makeWithReflect[T any](typ reflect.Type, kind reflect.Kind) (out func() T) {
	types := getTypes(typ, kind)
	return func() (res T) {
		val := reflect.ValueOf(&res).Elem()
		for _, elemType := range types {
			created := reflect.New(elemType)
			val.Set(created)
			val = val.Elem()
		}

		return res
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
