/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import java.io.PrintWriter;
import java.util.List;
import java.util.function.Function;

import org.apache.flink.api.java.utils.ParameterTool;
import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.runner.LineTransformer;
import com.amazon.randomcutforest.util.ShingleBuilder;

public class AnomalyDetector {
    protected final ParameterTool parameter;
    protected final Function<RandomCutForest, LineTransformer> algorithmInitializer;
    protected LineTransformer algorithm;
    protected ShingleBuilder shingleBuilder;
    protected double[] pointBuffer;
    protected double[] shingleBuffer;
    protected String detectorName;

    public AnomalyDetector(ParameterTool parameter, Function<RandomCutForest, LineTransformer> algorithmInitializer) {
    	this.parameter = parameter;
        this.algorithmInitializer = algorithmInitializer;
    }

    public void setDetectorName(String detectorName) {
        this.detectorName = detectorName;
    }

    protected String buildParameterSnapshot() {
        StringBuilder sb = new StringBuilder();
        sb.append("RcfShingleSize=").append(parameter.get("RcfShingleSize", "1"));
        sb.append(", RcfShingleCyclic=").append(parameter.get("RcfShingleCyclic", "false"));
        sb.append(", RcfNumberOfTrees=").append(parameter.get("RcfNumberOfTrees", "50"));
        sb.append(", RcfSampleSize=").append(parameter.get("RcfSampleSize", "8192"));
        sb.append(", RcfLambda=").append(parameter.get("RcfLambda", "0.00001220703125"));
        sb.append(", RcfRandomSeed=").append(parameter.get("RcfRandomSeed", "42"));
        return sb.toString();
    }
  
    public List<String> run(Double[] values) {
            if (pointBuffer == null) {
                prepareAlgorithm(values.length);
            }
            
			return processLine(values);
    }

    protected void prepareAlgorithm(int dimensions) {
        pointBuffer = new double[dimensions];
        shingleBuilder = new ShingleBuilder(dimensions, Integer.parseInt(parameter.get("RcfShingleSize", "1")),
        		Boolean.parseBoolean(parameter.get("RcfShingleCyclic", "false")));
        shingleBuffer = new double[shingleBuilder.getShingledPointSize()];

        RandomCutForest forest = RandomCutForest.builder()
        		.numberOfTrees(Integer.parseInt(parameter.get("RcfNumberOfTrees", "50")))
                .sampleSize(Integer.parseInt(parameter.get("RcfSampleSize", "8192")))
                .dimensions(shingleBuilder.getShingledPointSize())
                .lambda(Double.parseDouble(parameter.get("RcfLambda", "0.00001220703125")))
                .randomSeed(Integer.parseInt(parameter.get("RcfRandomSeed", "42")))
                .build();

        algorithm = algorithmInitializer.apply(forest);
    }
   
    protected List<String> processLine(Double[] values) {
        if (values.length != pointBuffer.length) {
            StringBuilder msg = new StringBuilder();
            msg.append("Wrong number of values. ");
            if (detectorName != null) {
                msg.append("DetectorName=").append(detectorName).append(", ");
            }
            msg.append("Expected dimensions: ").append(pointBuffer.length);
            msg.append(", Actual dimensions: ").append(values.length);
            msg.append(", Shingle size: ").append(shingleBuffer != null ? shingleBuffer.length : "N/A");
            msg.append(" | Parameters: {").append(buildParameterSnapshot()).append("}");
            throw new IllegalArgumentException(msg.toString());
        }

        addPoint(values);
        shingleBuilder.addPoint(pointBuffer);

        List<String> result;
        if (shingleBuilder.isFull()) {
            shingleBuilder.getShingle(shingleBuffer);
            result = algorithm.getResultValues(shingleBuffer);
        } else {
            result = algorithm.getEmptyResultValue();
        }

		return result;
    }

   
    protected void addPoint(Double[] val) {
        for (int i = 0; i < pointBuffer.length; i++) {
            pointBuffer[i] = val[i];
        }
    }

    protected void finish(PrintWriter out) {

    }

 
    protected int getPointSize() {
        return pointBuffer != null ? pointBuffer.length : 0;
    }

    protected int getShingleSize() {
        return shingleBuffer != null ? shingleBuffer.length : 0;
    }
}
